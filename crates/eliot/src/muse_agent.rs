//! One ACP process per Swarm session. Only its unanswered prompt and local
//! return address live in the mailbox; the Agent credential stays in memory.
use clap::{Parser, Subcommand};
use eliot_core::{ProviderHoldSource, api::ProviderHoldsResponse};
use eliot_plugin_muse_agent::{NAME, PICKUP_TIMEOUT};
use notify::{RecursiveMode, Watcher};
use serde::{Deserialize, Serialize};
use serde_json::{Value, json};
use std::{
    collections::HashMap,
    fs,
    io::{self, BufRead},
    path::{Path, PathBuf},
};
use tokio::{
    io::{AsyncBufReadExt, AsyncReadExt, AsyncWriteExt, BufReader},
    net::{TcpListener, TcpStream},
    time::{Duration, Instant, timeout_at},
};
use ulid::Ulid;

type Result<T> = std::result::Result<T, Box<dyn std::error::Error>>;

#[derive(Parser)]
#[command(name = "muse-agent", version)]
struct Args {
    #[arg(long, global = true)]
    data_dir: Option<PathBuf>,
    #[arg(long, global = true)]
    task: Option<Ulid>,
    #[command(subcommand)]
    command: Option<Command>,
}

#[derive(Subcommand, Serialize, Deserialize)]
enum Command {
    Next {
        #[arg(long)]
        wait: bool,
    },
    Status,
    Read {
        file: String,
    },
    Say {
        text: String,
    },
    Done {
        text: String,
    },
    NoChange {
        text: String,
    },
    Blocked {
        text: String,
    },
}

#[derive(Serialize, Deserialize)]
struct Mail {
    task: String,
    rev: i64,
    worktree: String,
    session: String,
    prompt: String,
    ticket: String,
    port: u16,
    #[serde(default)]
    pickup_since: Option<u128>,
}

impl Mail {
    // The shared lock lasts exactly as long as the prompt. A crash leaves
    // the text for session/load, but no live entry or port to probe.
    fn publish(&self, dir: &Path) -> Result<fs::File> {
        let file = dir.join(format!("{}.json", self.task));
        let temp = file.with_extension("tmp");
        fs::write(&temp, serde_json::to_vec(self)?)?;
        let handle = fs::File::open(&temp)?;
        handle.lock_shared()?;
        fs::rename(temp, file)?;
        Ok(handle)
    }

    fn update(&self, update: Value) {
        println!(
            "{}",
            json!({"jsonrpc":"2.0","method":"session/update","params":{"sessionId":self.session,"update":update}})
        );
    }

    fn message(&self, text: &str, complete: bool) {
        self.update(
            json!({"sessionUpdate":"agent_message_chunk","content":{"type":"text","text":text},
            "_meta":{"eliot/messageComplete":complete}}),
        );
    }

    fn status(&self) -> String {
        format!("{}  {}  {}\n", self.task, self.session, self.worktree)
    }
}

#[tokio::main(flavor = "current_thread")]
pub async fn entry(args: impl Iterator<Item = std::ffi::OsString>) -> std::process::ExitCode {
    if let Err(error) = run(Args::parse_from(args)).await {
        eprintln!("{error}");
        return std::process::ExitCode::FAILURE;
    }
    std::process::ExitCode::SUCCESS
}

async fn run(args: Args) -> Result<()> {
    let root = eliot_client::resolve_data_dir(args.data_dir.as_deref())?;
    eliot_plugin::harness_settings::set_config_file(root.join("config.toml"));
    let settings = eliot_plugin_muse_agent::settings()?;
    let dir = root.join(&settings.mailbox);
    fs::create_dir_all(&dir)?;
    if matches!(args.command, Some(Command::Next { .. }))
        && let Err(error) = clear_pickup_hold(&root).await
    {
        eprintln!("Could not clear Muse Agent hold: {error}");
    }
    match args.command {
        Some(cmd) => shell(&dir, args.task.map(|id| id.to_string()).as_deref(), cmd).await,
        None => serve(&root, &dir, settings).await,
    }
}

async fn clear_pickup_hold(root: &Path) -> Result<()> {
    let source = ProviderHoldSource::from_code(NAME, PICKUP_TIMEOUT);
    let page: ProviderHoldsResponse =
        eliot_client::client_call_typed(root, "provider.holds", &json!({})).await?;
    for hold in page.holds {
        if hold.source.as_ref() == Some(&source) {
            eliot_client::client_call(
                root,
                "provider.clear_hold",
                json!({"id":Ulid::generate().to_string(),"scope":hold.scope}),
            )
            .await?;
        }
    }
    Ok(())
}

async fn shell(dir: &Path, task: Option<&str>, cmd: Command) -> Result<()> {
    let wait = matches!(cmd, Command::Next { wait: true });
    let (tx, rx) = std::sync::mpsc::channel();
    let _watcher = if wait {
        let mut watcher =
            notify::recommended_watcher(move |event: notify::Result<notify::Event>| {
                if !matches!(event, Ok(e) if e.kind.is_access()) {
                    let _ = tx.send(());
                }
            })?;
        watcher.watch(dir, RecursiveMode::NonRecursive)?;
        Some(watcher)
    } else {
        None
    };
    let mut pending = Vec::<Mail>::new();
    loop {
        let mut notice = false;
        for entry in fs::read_dir(dir)? {
            let path = entry?.path();
            let id = path
                .file_stem()
                .and_then(|s| s.to_str())
                .unwrap_or_default();
            match path.extension().and_then(|s| s.to_str()) {
                Some("notice") => {
                    let reason = fs::read_to_string(&path)?;
                    fs::rename(&path, path.with_extension("closed"))?;
                    if !wait && task == Some(id) && !path.with_extension("json").exists() {
                        return Err(format!("{id}: {reason}").into());
                    }
                    eprintln!("{id}: {reason}");
                    notice = true;
                }
                Some("json") if task.is_none_or(|t| t == id) => {
                    let file = fs::File::open(&path)?;
                    match file.try_lock() {
                        Err(fs::TryLockError::WouldBlock) => {
                            pending.push(serde_json::from_reader(io::BufReader::new(file))?);
                        }
                        Ok(()) if task.is_some() && !wait => {
                            return Err(format!("{id}: session ended").into());
                        }
                        Ok(()) => {}
                        Err(fs::TryLockError::Error(e)) => return Err(e.into()),
                    }
                }
                _ => {}
            }
        }
        if let Some(id) = task
            && !wait
            && pending.is_empty()
            && let Ok(reason) = fs::read_to_string(dir.join(format!("{id}.closed")))
        {
            return Err(format!("{id}: {reason}").into());
        }
        if notice && task.is_none() && !matches!(cmd, Command::Next { .. } | Command::Status) {
            return Err(
                "Task interrupted or stopped; use next to select the remaining work".into(),
            );
        }
        if !pending.is_empty() || !wait || (notice && task.is_none()) {
            break;
        }
        rx.recv()?;
    }
    pending.sort_by(|a, b| a.ticket.cmp(&b.ticket));
    if matches!(cmd, Command::Status) && task.is_none() {
        for m in pending {
            print!("{}", m.status());
        }
        return Ok(());
    }
    let m = pending.first().ok_or("No pending Task")?;
    if pending.len() != 1 && !matches!(cmd, Command::Next { .. }) {
        return Err("Multiple Tasks; specify --task ID".into());
    }
    let mut socket = match TcpStream::connect(("127.0.0.1", m.port)).await {
        Err(e) if e.kind() == io::ErrorKind::ConnectionRefused => {
            return Err(format!("{}: session ended", m.task).into());
        }
        result => result?,
    };
    socket
        .write_all(&serde_json::to_vec(&(&m.ticket, cmd))?)
        .await?;
    socket.shutdown().await?;
    let mut reply = String::new();
    socket.read_to_string(&mut reply).await?;
    let result: std::result::Result<String, String> = serde_json::from_str(&reply)?;
    print!("{}", result?);
    Ok(())
}

fn reply(id: &Value, result: Value) {
    println!("{}", json!({"jsonrpc":"2.0","id":id,"result":result}));
}

#[derive(Deserialize)]
struct Card {
    id: String,
    rev: i64,
}

fn card(cwd: &str) -> Result<Card> {
    let text = fs::read_to_string(Path::new(cwd).join(".swarm/task.md"))?;
    let header = text.split("+++\n").nth(1).ok_or("Missing Task header")?;
    Ok(toml::from_str(header)?)
}

struct Session {
    mail: Mail,
    env: HashMap<String, String>,
    request: Option<(Value, fs::File)>,
    pickup: Option<(
        Instant,
        notify::RecommendedWatcher,
        tokio::sync::mpsc::Receiver<()>,
    )>,
    unread_steer: bool,
    pages: HashMap<String, io::BufReader<fs::File>>,
}

impl Session {
    fn await_pickup(&mut self, timeout: Duration) -> Result<()> {
        // The prompt is still in the mailbox and no start is saved: work
        // ended the count before the restart, and the prompt that recovers
        // the Task does not start it again. finish clears the prompt, so a
        // new turn starts its own count.
        if self.mail.pickup_since.is_none() && !self.mail.prompt.is_empty() {
            return Ok(());
        }
        let (tx, rx) = tokio::sync::mpsc::channel(1);
        let root = PathBuf::from(&self.mail.worktree);
        let mut watcher =
            notify::recommended_watcher(move |event: notify::Result<notify::Event>| {
                if let Ok(event) = event
                    && !event.kind.is_access()
                    && event.paths.iter().any(|path| {
                        path.strip_prefix(&root)
                            .is_ok_and(|p| !p.starts_with(".git") && !p.starts_with(".swarm"))
                    })
                {
                    let _ = tx.try_send(());
                }
            })?;
        watcher.watch(Path::new(&self.mail.worktree), RecursiveMode::Recursive)?;
        // The first unanswered prompt starts the count. Its time is saved
        // in the mailbox, so a prompt that recovers the Task after a daemon
        // restart goes on with it instead of starting again.
        let now = eliot_client::startup::daemon_now_ms();
        let start = *self.mail.pickup_since.get_or_insert(now);
        let remaining = (start + timeout.as_millis()).saturating_sub(now);
        let remaining = Duration::from_millis(remaining.min(u64::MAX as u128) as u64);
        self.pickup = Some((Instant::now() + remaining, watcher, rx));
        Ok(())
    }

    // Work took the Task: the count ends, and its saved start goes with it.
    fn end_pickup(&mut self, dir: &Path) -> Result<()> {
        self.pickup = None;
        if self.mail.pickup_since.take().is_some()
            && let Some((id, _)) = self.request.take()
        {
            let handle = self.mail.publish(dir)?;
            self.request = Some((id, handle));
        }
        Ok(())
    }

    fn open(params: &Value, dir: &Path, port: u16) -> Result<Self> {
        let cwd = params["cwd"].as_str().ok_or("Missing worktree")?;
        let Card { id, rev } = card(cwd)?;
        let mcp = params["mcpServers"]
            .as_array()
            .and_then(|servers| {
                servers
                    .iter()
                    .find(|m| m["name"] == eliot_plugin::native_cli::WORKER_SWARM_MCP_SERVER_NAME)
            })
            .ok_or("Missing Swarm MCP server")?;
        let env = mcp["env"]
            .as_array()
            .ok_or("Missing Swarm MCP identity")?
            .iter()
            .filter_map(|v| Some((v["name"].as_str()?.into(), v["value"].as_str()?.into())))
            .collect();
        let session = params["sessionId"]
            .as_str()
            .map(str::to_owned)
            .unwrap_or_else(|| Ulid::generate().to_string());
        let mut mail = Mail {
            task: Ulid::from_string(&id)?.to_string(),
            rev,
            worktree: cwd.into(),
            session,
            prompt: String::new(),
            ticket: String::new(),
            port,
            pickup_since: None,
        };
        if params["sessionId"].is_string()
            && let Ok(bytes) = fs::read(dir.join(format!("{}.json", mail.task)))
        {
            let old: Mail = serde_json::from_slice(&bytes)?;
            if old.session == mail.session {
                mail.prompt = old.prompt;
                mail.pickup_since = old.pickup_since;
            }
        }
        Ok(Self {
            mail,
            env,
            request: None,
            pickup: None,
            unread_steer: false,
            pages: HashMap::new(),
        })
    }

    fn prompt(&mut self, dir: &Path, id: &Value, params: &Value, steer: bool) -> Result<()> {
        let request_id = if steer {
            let Some((active, _)) = &self.request else {
                reply(id, json!({"outcome":"promptRequired"}));
                return Ok(());
            };
            active.clone()
        } else {
            id.clone()
        };
        let m = &mut self.mail;
        let text = params["prompt"]
            .as_array()
            .ok_or("Missing prompt")?
            .iter()
            .filter_map(|block| block["text"].as_str())
            .collect::<Vec<_>>()
            .join("\n");
        m.rev = card(&m.worktree)?.rev;
        if !m.prompt.is_empty() && m.prompt != text {
            m.prompt.push_str("\n\n");
            m.prompt.push_str(&text);
        } else {
            m.prompt = text;
        }
        self.unread_steer = steer;
        if !steer {
            m.ticket = Ulid::generate().to_string();
            m.update(
                json!({"sessionUpdate":"agent_thought_chunk","content":{"type":"text","text":""}}),
            );
        }
        self.request = Some((request_id, m.publish(dir)?));
        if steer {
            reply(id, json!({"outcome":"injected"}));
        }
        Ok(())
    }

    fn finish(&mut self, dir: &Path, reason: Option<&str>) -> Result<()> {
        self.pickup = None;
        self.mail.pickup_since = None;
        let m = &mut self.mail;
        if !m.prompt.is_empty() {
            fs::remove_file(dir.join(format!("{}.json", m.task)))?;
            m.prompt.clear();
        }
        if let Some(reason) = reason {
            fs::write(dir.join(format!("{}.notice", m.task)), reason)?;
        } else {
            m.ticket.clear();
            let _ = fs::remove_file(dir.join(format!("{}.closed", m.task)));
        }
        if let Some((id, _)) = self.request.take() {
            reply(
                &id,
                json!({"stopReason":if reason.is_some(){"cancelled"}else{"end_turn"}}),
            );
        }
        self.pages.clear();
        Ok(())
    }

    fn read(&mut self, file: &str, lines: usize) -> Result<String> {
        let m = &self.mail;
        let path = eliot_plugin::edit_path::normalize(&m.worktree, file)?;
        if !self.pages.contains_key(&path) {
            let input = fs::File::open(Path::new(&m.worktree).join(&path))?;
            self.pages.insert(path.clone(), io::BufReader::new(input));
        }
        let input = self.pages.get_mut(&path).unwrap();
        let mut page = String::new();
        for _ in 0..lines {
            if input.read_line(&mut page)? == 0 {
                break;
            }
        }
        let more = !input.fill_buf()?.is_empty();
        m.update(
            json!({"sessionUpdate":"tool_call","toolCallId":Ulid::generate().to_string(),
            "title":"Read","kind":"read","status":"completed","rawInput":{"path":path},
            "rawOutput":{"bytes":page.len(),"truncated":more}}),
        );
        if more {
            page.push_str(&format!("\n[More: read {file}]\n"));
        } else {
            self.pages.remove(&path);
        }
        Ok(page)
    }

    async fn run(&mut self, root: &Path, dir: &Path, lines: usize, bytes: &[u8]) -> Result<String> {
        let (ticket, cmd): (String, Command) = serde_json::from_slice(bytes)?;
        if ticket != self.mail.ticket {
            return Err("Task changed; use next".into());
        }
        if matches!(cmd, Command::Status) {
            return Ok(self.mail.status());
        }
        if matches!(cmd, Command::Next { .. }) {
            let card = fs::read_to_string(Path::new(&self.mail.worktree).join(".swarm/task.md"))?;
            self.unread_steer = false;
            return Ok(format!(
                "Task: {}\nWorktree: {}\nSession: {}\n\n{card}\n{}\n",
                self.mail.task, self.mail.worktree, self.mail.session, self.mail.prompt
            ));
        }
        if self.request.is_none() || self.unread_steer {
            return Err("Task changed; use next".into());
        }
        self.end_pickup(dir)?;
        let m = &self.mail;
        let (method, text, no_change) = match cmd {
            Command::Read { file } => return self.read(&file, lines),
            Command::Say { text } => {
                m.message(&text, true);
                return Ok(String::new());
            }
            Command::Done { text } => ("task.done", text, false),
            Command::NoChange { text } => ("task.done", text, true),
            Command::Blocked { text } => ("task.blocked", text, false),
            _ => return Err("Not a session command".into()),
        };
        let field = |key: &str| self.env.get(key).ok_or("Missing Agent MCP identity");
        let id = Ulid::generate().to_string();
        let result = eliot_client::client_call_with_explicit_agent_mcp_tool(
            root,
            method,
            json!({"id":id,"rev":m.rev,"text":text,"no_change":no_change}),
            eliot_client::AgentMcpToolCall {
                id: &id,
                read_only: false,
            },
            field("ELIOT_AGENT_ID")?,
            field("ELIOT_AGENT_GENERATION")?.parse()?,
            field("ELIOT_AGENT_TOKEN")?,
        )
        .await?;
        m.message(&text, false);
        self.finish(dir, None)?;
        Ok(format!("{result}\n"))
    }
}

async fn serve(root: &Path, dir: &Path, settings: eliot_plugin_muse_agent::Settings) -> Result<()> {
    let listener = TcpListener::bind(("127.0.0.1", 0)).await?;
    let mut stdin = BufReader::new(tokio::io::stdin()).lines();
    let mut session: Option<Session> = None;
    let timeout = Duration::from_secs(settings.pickup_timeout_secs.get().into());
    loop {
        let connected = session.is_some();
        let pickup = session.as_mut().and_then(|s| s.pickup.as_mut());
        let waiting = pickup.is_some();
        let line = tokio::select! {
            line = stdin.next_line() => line?,
            edited = async {
                let (deadline, _, edits) = pickup.unwrap();
                timeout_at(*deadline, edits.recv()).await
            }, if waiting => {
                let s = session.as_mut().unwrap();
                if edited.is_ok() {
                    s.end_pickup(dir)?;
                    continue;
                }
                let (id, _) = s.request.take().unwrap();
                s.finish(dir, None)?;
                let retry_after = eliot_client::startup::daemon_now_ms() + timeout.as_millis();
                println!("{}", json!({"jsonrpc":"2.0","id":id,"error":{
                    "code":-32000,"message":"Muse Agent did not take the Task in time.",
                    "data":{"retry_after":retry_after}
                }}));
                continue;
            }
            accepted = listener.accept(), if connected => {
                let (mut socket, _) = accepted?;
                let mut bytes = Vec::new();
                socket.read_to_end(&mut bytes).await?;
                let result = session.as_mut().unwrap()
                    .run(root, dir, settings.page_lines.get(), &bytes).await
                    .map_err(|e| e.to_string());
                let _ = socket.write_all(&serde_json::to_vec(&result)?).await;
                continue;
            }
        };
        let Some(line) = line else { return Ok(()) };
        let frame: Value = serde_json::from_str(&line)?;
        let (id, params) = (&frame["id"], &frame["params"]);
        match frame["method"].as_str().unwrap_or_default() {
            "initialize" => reply(
                id,
                json!({
                    "protocolVersion":1,
                    "agentCapabilities":{"loadSession":true,"sessionCapabilities":{"resume":{}}},
                    "_meta":{"steering":{"supported":true}}
                }),
            ),
            "session/new" | "session/load" | "session/resume" => {
                let s = Session::open(params, dir, listener.local_addr()?.port())?;
                reply(id, json!({"sessionId":s.mail.session}));
                session = Some(s);
            }
            "session/cancel" => {
                if let Some(s) = &mut session {
                    s.finish(dir, Some("Interrupted by Swarm"))?;
                }
            }
            "session/close" => {
                if let Some(s) = &mut session
                    && !s.mail.ticket.is_empty()
                {
                    s.finish(dir, Some("Stopped by Swarm"))?;
                }
                reply(id, json!({}));
                return Ok(());
            }
            method if method == "session/prompt" || method == settings.steer_mechanism => {
                let s = session.as_mut().ok_or("Missing session")?;
                let steer = method != "session/prompt";
                if !steer {
                    s.await_pickup(timeout)?;
                }
                s.prompt(dir, id, params, steer)?;
            }
            _ if !id.is_null() => println!(
                "{}",
                json!({
                    "jsonrpc":"2.0","id":id,"error":{"code":-32601,"message":"Unsupported ACP method"}
                })
            ),
            _ => {}
        }
    }
}
