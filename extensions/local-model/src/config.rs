use super::{endpoint::Endpoint, profile::ProfileSpec};
use serde::{Deserialize, de::DeserializeOwned};
use std::{
    error::Error,
    fs::File,
    io::{self, Read},
    path::{Path, PathBuf},
    time::Duration,
};

pub type Result<T> = std::result::Result<T, Box<dyn Error + Send + Sync>>;
const FILE_LIMIT: u64 = 1024 * 1024;

#[derive(Deserialize)]
struct ExtensionFile {
    exe: PathBuf,
    config: PathBuf,
    log_dir: PathBuf,
    #[serde(default = "basalt")]
    backend: String,
    #[serde(default = "profile")]
    swarm_profile: String,
    #[serde(default = "load_timeout")]
    load_timeout_s: u64,
    #[serde(default = "output_limit")]
    output_limit: u64,
    #[serde(default)]
    efforts: Vec<String>,
    swarm_data_dir: Option<PathBuf>,
}

#[derive(Default, Deserialize)]
struct BasaltFile {
    #[serde(default)]
    server: Server,
    #[serde(default)]
    models: Vec<Model>,
}

#[derive(Deserialize)]
struct Server {
    #[serde(default = "local_host")]
    host: String,
    #[serde(default = "local_port")]
    port: u16,
}

impl Default for Server {
    fn default() -> Self {
        Self {
            host: local_host(),
            port: local_port(),
        }
    }
}

#[derive(Default, Deserialize)]
struct Model {
    alias: Option<String>,
    #[serde(rename = "max-context")]
    context: Option<u64>,
}

fn basalt() -> String {
    "basalt".into()
}
fn profile() -> String {
    "opencode-basalt".into()
}
fn load_timeout() -> u64 {
    300
}
fn output_limit() -> u64 {
    32_768
}
fn local_host() -> String {
    "127.0.0.1".into()
}
fn local_port() -> u16 {
    8080
}

fn invalid(detail: &'static str) -> Box<dyn Error + Send + Sync> {
    io::Error::new(io::ErrorKind::InvalidInput, detail).into()
}

fn read_config<T: DeserializeOwned>(path: &Path) -> Result<T> {
    // A FIFO is not a configuration file. Check before opening to avoid
    // treating it as a readable declared endpoint source.
    let metadata = std::fs::metadata(path)?;
    if !metadata.is_file() || metadata.len() > FILE_LIMIT {
        return Err(invalid("configuration must be a bounded regular JSON file"));
    }
    let mut bytes = Vec::new();
    File::open(path)?
        .take(FILE_LIMIT + 1)
        .read_to_end(&mut bytes)?;
    if bytes.len() as u64 > FILE_LIMIT {
        return Err(invalid("configuration exceeds the read bound"));
    }
    Ok(serde_json::from_slice(&bytes)?)
}

pub struct Config {
    pub extension_config: PathBuf,
    pub executable: PathBuf,
    pub server_config: PathBuf,
    pub log_dir: PathBuf,
    pub load_timeout: Duration,
    pub swarm_data_dir: Option<PathBuf>,
    pub endpoint: Endpoint,
    model: Model,
    output_limit: u64,
    efforts: Vec<String>,
    profile_name: String,
    provider_id: String,
}

impl Config {
    pub fn load(path: &Path) -> Result<Self> {
        let extension_config = path.canonicalize()?;
        let file: ExtensionFile = read_config(&extension_config)?;
        if file.backend != "basalt" {
            return Err(invalid("this extension supports only Basalt"));
        }
        if !file.exe.is_absolute()
            || !file.config.is_absolute()
            || !file.log_dir.is_absolute()
            || file
                .swarm_data_dir
                .as_ref()
                .is_some_and(|p| !p.is_absolute())
        {
            return Err(invalid(
                "Basalt executable, config, logs and daemon root must use absolute paths",
            ));
        }
        if !(1..=3600).contains(&file.load_timeout_s) || file.output_limit == 0 {
            return Err(invalid("invalid load timeout or output limit"));
        }
        // A missing executable need not prevent read-only checks of an
        // already-reachable external server. Validate it on managed start.
        let server_config = file.config.canonicalize()?;
        let target: BasaltFile = read_config(&server_config)?;
        Ok(Self {
            extension_config,
            executable: file.exe,
            server_config,
            log_dir: file.log_dir,
            load_timeout: Duration::from_secs(file.load_timeout_s),
            swarm_data_dir: file.swarm_data_dir,
            endpoint: Endpoint::new(&target.server.host, target.server.port)?,
            model: target.models.into_iter().next().unwrap_or_default(),
            output_limit: file.output_limit,
            efforts: file.efforts,
            profile_name: file.swarm_profile,
            provider_id: file.backend,
        })
    }

    pub fn alias(&self) -> Result<&str> {
        self.model
            .alias
            .as_deref()
            .filter(|s| !s.trim().is_empty())
            .ok_or_else(|| invalid("Basalt config has no model alias"))
    }

    pub fn profile(&self) -> Result<ProfileSpec<'_>> {
        Ok(ProfileSpec {
            alias: self.alias()?,
            endpoint: &self.endpoint,
            context: self
                .model
                .context
                .ok_or_else(|| invalid("Basalt config has no max-context"))?,
            output: self.output_limit,
            efforts: &self.efforts,
            profile_name: &self.profile_name,
            provider_id: &self.provider_id,
        })
    }
}
