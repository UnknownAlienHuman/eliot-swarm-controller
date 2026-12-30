//! swarm-local: start Basalt, load a model, unload it, stop Basalt.
//! Four commands (`models`, `up`, `unload`, `down`); every answer is one JSON.

use serde_json::{Value, json};
use std::{
    collections::BTreeMap,
    env, fs,
    path::{Path, PathBuf},
    process::{Command, Stdio},
    time::{Duration, Instant, SystemTime},
};

type Result<T> = std::result::Result<T, Box<dyn std::error::Error>>;

const LOAD_WAIT: Duration = Duration::from_secs(300);
const START_WAIT: Duration = Duration::from_secs(60);
const MIN_CONTEXT: u64 = 32768;

struct Model {
    id: String,
    file: String,
    context: u64,
}

/// The whole tool: our record in local-model.json plus the Basalt
/// configuration it points at. Unknown keys of local-model.json (the
/// owner's own entries) are kept untouched.
struct Tool {
    record_path: PathBuf,
    record: Value,
    url: String,
    models: Vec<Model>,
    client: reqwest::Client,
    /// Smaller settings being tried in this run; they move into the record
    /// only when a load succeeds with them.
    fit_try: BTreeMap<String, Value>,
}

fn get<'a>(value: &'a Value, key: &str) -> Option<&'a Value> {
    value.as_object()?.get(key)
}

fn path_of(value: &Value, key: &str) -> Option<PathBuf> {
    get(value, key)?.as_str().map(PathBuf::from)
}

fn slug(path: &Path) -> String {
    let stem = path
        .file_stem()
        .map(|s| s.to_string_lossy().to_lowercase())
        .unwrap_or_default();
    let mut out: String = stem
        .chars()
        .map(|c| if c.is_alphanumeric() { c } else { '-' })
        .collect();
    while out.contains("--") {
        out = out.replace("--", "-");
    }
    out.trim_matches('-').to_owned()
}

/// Files under root up to `depth` levels whose name passes `keep`.
fn walk(root: &Path, depth: usize, keep: &dyn Fn(&Path) -> bool, out: &mut Vec<PathBuf>) {
    let Ok(entries) = fs::read_dir(root) else {
        return;
    };
    for entry in entries.flatten() {
        let path = entry.path();
        if path.is_dir() {
            if depth > 0 {
                walk(&path, depth - 1, keep, out);
            }
        } else if keep(&path) {
            out.push(path);
        }
    }
}

fn is_basalt_config(path: &Path) -> bool {
    let name = path.file_name().unwrap_or_default().to_string_lossy();
    name.starts_with("basalt_config") && path.extension().is_some_and(|e| e == "json") && {
        fs::read(path)
            .ok()
            .and_then(|b| serde_json::from_slice::<Value>(&b).ok())
            .is_some_and(|v| v["models"].is_array())
    }
}

/// (host, port, models) of one Basalt configuration file.
fn read_basalt_config(path: &Path) -> Result<(String, u64, Vec<Model>)> {
    let settings: Value = serde_json::from_slice(&fs::read(path)?)?;
    let host = settings["server"]["host"]
        .as_str()
        .unwrap_or("127.0.0.1")
        .to_owned();
    let port = settings["server"]["port"].as_u64().unwrap_or(8080);
    let engine_ctx = settings["engine"]["max-context"].as_u64().unwrap_or(0);
    let models = settings["models"]
        .as_array()
        .cloned()
        .unwrap_or_default()
        .iter()
        .map(|m| Model {
            id: m["alias"].as_str().unwrap_or_default().to_owned(),
            file: m["model"].as_str().unwrap_or_default().to_owned(),
            context: m["max-context"].as_u64().unwrap_or(engine_ctx),
        })
        .collect();
    Ok((host, port, models))
}

impl Tool {
    fn load(record_path: PathBuf) -> Result<Self> {
        let mut record: Value = match fs::read(&record_path) {
            Ok(bytes) => serde_json::from_slice(&bytes)?,
            Err(_) => json!({}),
        };
        if path_of(&record, "exe").is_none() || path_of(&record, "config").is_none() {
            discover(&record_path, &mut record)?;
            fs::write(&record_path, serde_json::to_string_pretty(&record)?)?;
        }
        let config = path_of(&record, "config").ok_or("basalt configuration not found")?;
        let (host, port, mut models) = read_basalt_config(&config)?;
        let fit = fit_map(&record);
        for model in &mut models {
            if let Some(context) = fit.get(&model.id).and_then(|f| f["max-context"].as_u64()) {
                model.context = context;
            }
        }
        Ok(Self {
            record_path,
            record,
            url: format!("http://{host}:{port}"),
            models,
            client: reqwest::Client::builder()
                .no_proxy()
                .timeout(Duration::from_secs(5))
                .build()?,
            fit_try: BTreeMap::new(),
        })
    }

    fn save(&self) -> Result<()> {
        fs::write(
            &self.record_path,
            serde_json::to_string_pretty(&self.record)?,
        )?;
        Ok(())
    }

    fn pid(&self) -> Option<u32> {
        get(&self.record, "pid")?.as_u64()?.try_into().ok()
    }

    fn set_pid(&mut self, pid: Option<u32>) {
        let obj = self.record.as_object_mut().expect("record is an object");
        match pid {
            Some(pid) => {
                obj.insert("pid".into(), json!(pid));
                let now = SystemTime::now()
                    .duration_since(SystemTime::UNIX_EPOCH)
                    .map(|d| d.as_secs())
                    .unwrap_or(0);
                obj.insert("started".into(), json!(now));
            }
            None => {
                obj.remove("pid");
                obj.remove("started");
            }
        }
    }

    async fn get(&self, path: &str) -> Result<Value> {
        let response = self
            .client
            .get(format!("{}{path}", self.url))
            .send()
            .await?;
        Ok(serde_json::from_slice(&response.bytes().await?)?)
    }

    async fn post(&self, path: &str, body: Value) -> Result<(u16, Value)> {
        let response = self
            .client
            .post(format!("{}{path}", self.url))
            .timeout(LOAD_WAIT)
            .header("Content-Type", "application/json")
            .body(serde_json::to_vec(&body)?)
            .send()
            .await?;
        let code = response.status().as_u16();
        let bytes = response.bytes().await?;
        Ok((code, serde_json::from_slice(&bytes).unwrap_or(Value::Null)))
    }

    async fn up_server(&self) -> bool {
        self.get("/health")
            .await
            .is_ok_and(|h| h["service"] == "basalt")
    }

    /// Live rows of /v1/models, empty when the server is down.
    async fn rows(&self) -> Vec<Value> {
        self.get("/v1/models")
            .await
            .ok()
            .and_then(|v| v["data"].as_array().cloned())
            .unwrap_or_default()
    }

    fn model(&self, id: &str) -> Result<&Model> {
        self.models
            .iter()
            .find(|m| m.id == id)
            .ok_or_else(|| format!("model not configured: {id}").into())
    }

    /// The configuration Basalt is served with: the owner's file, or our
    /// copy beside local-model.json once smaller settings have been fitted.
    fn serve_config(&self) -> Result<PathBuf> {
        let base = path_of(&self.record, "config").ok_or("no basalt configuration")?;
        let mut fit = fit_map(&self.record);
        fit.append(&mut self.fit_try.clone());
        if fit.is_empty() {
            return Ok(base);
        }
        let mut settings: Value = serde_json::from_slice(&fs::read(&base)?)?;
        if let Some(models) = settings["models"].as_array_mut() {
            for model in models.iter_mut() {
                let fitted = model["alias"].as_str().and_then(|a| fit.get(a)).cloned();
                if let (Some(model), Some(Value::Object(fitted))) = (model.as_object_mut(), fitted)
                {
                    model.extend(fitted);
                }
            }
        }
        let target = self.record_path.with_file_name("swarm-local-fit.json");
        fs::write(&target, serde_json::to_string_pretty(&settings)?)?;
        Ok(target)
    }

    #[expect(
        clippy::disallowed_types,
        clippy::disallowed_methods,
        reason = "swarm-local is the Basalt process owner: starting the server is its one job."
    )]
    fn start_server(&mut self) -> Result<()> {
        let exe = path_of(&self.record, "exe").ok_or("no basalt executable")?;
        let config = self.serve_config()?;
        let cwd = exe
            .parent()
            .and_then(|bin| bin.parent())
            .ok_or("basalt executable is not in a bin directory")?
            .to_path_buf();
        let mut command = Command::new(&exe);
        command
            .args(["serve", "--config"])
            .arg(&config)
            .current_dir(cwd)
            .stdin(Stdio::null())
            .stdout(Stdio::null())
            .stderr(Stdio::null());
        #[cfg(windows)]
        {
            use std::os::windows::process::CommandExt;
            command.creation_flags(0x0800_0000); // CREATE_NO_WINDOW
            keep_output();
        }
        let child = command.spawn()?;
        self.set_pid(Some(child.id()));
        self.save()?;
        Ok(())
    }

    async fn wait_server(&self) -> Result<()> {
        let start = Instant::now();
        while start.elapsed() < START_WAIT {
            if self.up_server().await {
                return Ok(());
            }
            tokio::time::sleep_until(tokio::time::Instant::now() + Duration::from_millis(500))
                .await;
        }
        Err("basalt did not start".into())
    }

    /// After a kill the old server can keep answering for a few seconds;
    /// the next start must not race it for the port or the load call.
    async fn wait_down(&self) {
        let start = Instant::now();
        while start.elapsed() < START_WAIT && self.up_server().await {
            tokio::time::sleep_until(tokio::time::Instant::now() + Duration::from_millis(500))
                .await;
        }
    }

    #[expect(
        clippy::disallowed_types,
        clippy::disallowed_methods,
        reason = "swarm-local stops only the Basalt PID it recorded in local-model.json."
    )]
    fn stop_pid(&mut self) {
        if let Some(pid) = self.pid() {
            #[cfg(windows)]
            // The number can belong to another program after a restart of Windows.
            let _ = Command::new("taskkill")
                .args(["/F", "/T", "/FI", &format!("PID eq {pid}")])
                .args(["/FI", "IMAGENAME eq basalt.exe"])
                .output();
            #[cfg(not(windows))]
            let _ = Command::new("kill").arg(pid.to_string()).output();
            self.set_pid(None);
            let _ = self.save();
        }
    }

    /// One load attempt: POST, then watch the model row until it settles.
    async fn try_load(&self, id: &str) -> std::result::Result<(), String> {
        let (code, body) = self
            .post("/v1/load", json!({"model": id}))
            .await
            .map_err(|e| e.to_string())?;
        let refused = if code == 200 {
            None
        } else {
            Some(
                body["error"]["message"]
                    .as_str()
                    .map_or_else(|| format!("HTTP {code}"), str::to_owned),
            )
        };
        let start = Instant::now();
        loop {
            let rows = self.rows().await;
            match rows
                .iter()
                .find(|r| r["id"] == id)
                .and_then(|r| r["status"]["value"].as_str())
            {
                Some("loaded") => return Ok(()),
                Some("failed") => {
                    let error = rows
                        .iter()
                        .find(|r| r["id"] == id)
                        .and_then(|r| r["status"]["error"].as_str())
                        .map(str::to_owned);
                    return Err(error.or(refused).unwrap_or_else(|| "load failed".into()));
                }
                _ => {}
            }
            if let Some(reason) = &refused {
                return Err(reason.clone());
            }
            if start.elapsed() >= LOAD_WAIT {
                return Err(format!("{id} still loading"));
            }
            tokio::time::sleep_until(tokio::time::Instant::now() + Duration::from_secs(1)).await;
        }
    }

    async fn models(&self) -> Result<Value> {
        let down = !self.up_server().await;
        let rows = if down { Vec::new() } else { self.rows().await };
        let list: Vec<Value> = self
            .models
            .iter()
            .map(|model| {
                let row = rows.iter().find(|r| r["id"] == model.id);
                let status = row.and_then(|r| r["status"]["value"].as_str());
                let mut out = json!({
                    "id": model.id,
                    "file": model.file,
                    "context": model.context,
                    "state": if down {
                        "down"
                    } else if status == Some("loaded") {
                        "loaded"
                    } else if status == Some("loading") {
                        "loading"
                    } else {
                        "unloaded"
                    },
                });
                if status == Some("failed")
                    && let Some(error) = row.and_then(|r| r["status"]["error"].as_str())
                {
                    out["error"] = json!(error);
                }
                out
            })
            .collect();
        Ok(json!({"url": self.url, "models": list}))
    }

    async fn up(&mut self, id: &str) -> Result<Value> {
        let mut context = self.model(id)?.context;
        let mut one_request = fit_map(&self.record).contains_key(id);
        if !self.up_server().await {
            self.start_server()?;
            self.wait_server().await?;
        }
        loop {
            match self.try_load(id).await {
                Ok(()) => {
                    if let Some(fitted) = self.fit_try.remove(id) {
                        self.record
                            .as_object_mut()
                            .expect("record is an object")
                            .entry("fit")
                            .or_insert_with(|| json!({}))
                            .as_object_mut()
                            .expect("fit is an object")
                            .insert(id.to_owned(), fitted);
                        self.save()?;
                    }
                    return Ok(
                        json!({"model": id, "state": "loaded", "context": context, "url": self.url}),
                    );
                }
                Err(reason) => {
                    if one_request && context <= MIN_CONTEXT {
                        return Err(format!("cannot load {id}: {reason}").into());
                    }
                    if self.pid().is_none() {
                        return Err(format!(
                            "cannot load {id}: {reason}; the running basalt was not started by swarm-local"
                        )
                        .into());
                    }
                    // Does not fit: our copy of the settings with one request
                    // at a time, then with half the context, down to
                    // MIN_CONTEXT. The owner's file is never rewritten; what
                    // loads is remembered.
                    if one_request {
                        context = (context / 2).max(MIN_CONTEXT);
                    }
                    one_request = true;
                    self.fit_try.insert(
                        id.to_owned(),
                        json!({"max-running": 1, "max-context": context}),
                    );
                    self.stop_pid();
                    self.wait_down().await;
                    self.start_server()?;
                    self.wait_server().await?;
                    if let Some(model) = self.models.iter_mut().find(|m| m.id == id) {
                        model.context = context;
                    }
                }
            }
        }
    }

    async fn unload(&self, id: &str) -> Result<Value> {
        self.model(id)?;
        if !self.up_server().await {
            return Ok(json!({"model": id, "state": "down"}));
        }
        let (code, body) = self.post("/v1/unload", json!({"model": id})).await?;
        if code != 200 {
            let message = body["error"]["message"]
                .as_str()
                .map_or_else(|| format!("HTTP {code}"), str::to_owned);
            return Err(format!("cannot unload {id}: {message}").into());
        }
        Ok(json!({"model": id, "state": "unloaded"}))
    }

    fn down(&mut self) -> Value {
        self.stop_pid();
        json!({"state": "down"})
    }
}

/// Basalt outlives this command and must not hold its output open: whoever
/// reads the answer would wait for the end of the server.
#[cfg(windows)]
#[expect(
    unsafe_code,
    reason = "The standard library cannot stop the inheritance of handles yet (rust-lang/rust#146407)."
)]
fn keep_output() {
    use std::os::windows::io::AsRawHandle;
    use windows_sys::Win32::Foundation::{HANDLE_FLAG_INHERIT, SetHandleInformation};
    for handle in [
        std::io::stdout().as_raw_handle(),
        std::io::stderr().as_raw_handle(),
    ] {
        // SAFETY: both handles belong to this process and stay open.
        unsafe { SetHandleInformation(handle, HANDLE_FLAG_INHERIT, 0) };
    }
}

fn fit_map(record: &Value) -> BTreeMap<String, Value> {
    get(record, "fit")
        .and_then(Value::as_object)
        .map(|fit| fit.iter().map(|(k, v)| (k.clone(), v.clone())).collect())
        .unwrap_or_default()
}

/// Nothing configured: find basalt(.exe) and *.basalt under the usual
/// roots and write what was found into local-model.json.
#[expect(
    clippy::disallowed_types,
    clippy::disallowed_methods,
    reason = "Discovery validates its generated configuration by running basalt config check."
)]
fn discover(record_path: &Path, record: &mut Value) -> Result<()> {
    let is_basalt = |p: &Path| {
        p.file_name()
            .is_some_and(|n| n == "basalt.exe" || n == "basalt")
    };
    let mut exes = Vec::new();
    for folder in env::split_paths(&env::var_os("PATH").unwrap_or_default()) {
        walk(&folder, 0, &is_basalt, &mut exes);
    }
    let mut roots = vec![PathBuf::from("C:/Tools")];
    if let Some(pf) = env::var_os("ProgramFiles") {
        roots.push(PathBuf::from(pf));
    }
    if let Some(local) = env::var_os("LOCALAPPDATA") {
        roots.push(PathBuf::from(local).join("Programs"));
    }
    roots.push(PathBuf::from("C:/Models"));
    let mut configs = Vec::new();
    let mut model_files = Vec::new();
    for root in &roots {
        walk(root, 3, &is_basalt, &mut exes);
        walk(root, 3, &|p| is_basalt_config(p), &mut configs);
        walk(
            root,
            3,
            &|p| p.extension().is_some_and(|e| e == "basalt"),
            &mut model_files,
        );
    }
    let exe = exes.first().ok_or("basalt not found")?.clone();
    let referenced: Vec<String> = configs
        .iter()
        .filter_map(|c| read_basalt_config(c).ok())
        .flat_map(|(_, _, models)| models.into_iter().map(|m| m.file))
        .collect();
    let orphans: Vec<PathBuf> = model_files
        .iter()
        .filter(|f| !referenced.iter().any(|r| Path::new(r) == *f))
        .cloned()
        .collect();
    let obj = record.as_object_mut().ok_or("record is not an object")?;
    obj.insert("exe".into(), json!(exe.to_string_lossy()));
    if orphans.is_empty() {
        let config = configs.first().ok_or("no basalt configuration found")?;
        obj.insert("config".into(), json!(config.to_string_lossy()));
        return Ok(());
    }
    // Model files no configuration names get our own configuration beside
    // local-model.json, checked by basalt itself before it is recorded.
    let mut settings = configs
        .first()
        .and_then(|c| fs::read(c).ok())
        .and_then(|b| serde_json::from_slice::<Value>(&b).ok())
        .unwrap_or_else(|| json!({"version": 2, "server": {"host": "127.0.0.1", "port": 8081}}));
    settings["models"] = json!(
        orphans
            .iter()
            .map(|f| json!({"alias": slug(f), "model": f.to_string_lossy()}))
            .collect::<Vec<_>>()
    );
    let target = record_path.with_file_name("swarm-local-models.json");
    fs::write(&target, serde_json::to_string_pretty(&settings)?)?;
    let check = Command::new(&exe)
        .args(["config", "check"])
        .arg(&target)
        .output()?;
    if !check.status.success() {
        return Err(format!(
            "generated configuration failed basalt config check: {}",
            String::from_utf8_lossy(&check.stderr)
        )
        .into());
    }
    obj.insert("config".into(), json!(target.to_string_lossy()));
    Ok(())
}

#[tokio::main(flavor = "current_thread")]
async fn main() {
    let code = match run().await {
        Ok(value) => {
            println!("{}", serde_json::to_string(&value).unwrap_or_default());
            0
        }
        Err(e) => {
            println!("{}", json!({"error": e.to_string()}));
            1
        }
    };
    std::process::exit(code);
}

async fn run() -> Result<Value> {
    let mut args: Vec<String> = env::args().skip(1).collect();
    let mut config_path: Option<PathBuf> =
        env::var_os("SWARM_LOCAL_MODEL_CONFIG").map(PathBuf::from);
    if let Some(pos) = args.iter().position(|a| a == "--config") {
        config_path = args.get(pos + 1).map(PathBuf::from);
        args.drain(pos..=pos + 1);
    }
    let record_path = match config_path {
        Some(path) => path,
        None => env::current_exe()?.with_file_name("local-model.json"),
    };
    let command = args.first().cloned().unwrap_or_default();
    let model_arg = |args: &[String]| -> Result<String> {
        args.iter()
            .position(|a| a == "--model")
            .and_then(|pos| args.get(pos + 1))
            .cloned()
            .ok_or_else(|| "missing --model ID".into())
    };
    let mut tool = Tool::load(record_path)?;
    match command.as_str() {
        "models" => tool.models().await,
        "up" => tool.up(&model_arg(&args)?).await,
        "unload" => tool.unload(&model_arg(&args)?).await,
        "down" => Ok(tool.down()),
        _ => Err("expected one of: models, up --model ID, unload --model ID, down".into()),
    }
}
