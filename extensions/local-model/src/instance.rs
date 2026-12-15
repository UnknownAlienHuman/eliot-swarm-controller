use super::{Action, Result, Server};
use serde::{Deserialize, Serialize};
use std::{
    fs::{self, File},
    io::{self, Write},
    path::PathBuf,
    time::{Duration, Instant},
};
use ulid::Ulid;

#[cfg(target_os = "linux")]
use eliot_client::platform::linux_process::{read_linux_process_stat, recorded_process_alive};
#[cfg(windows)]
use eliot_client::platform::windows::{background_job, recorded_process_alive};

#[derive(Serialize, Deserialize)]
pub(super) struct Instance {
    launch: String,
    pid: u32,
    birth: u64,
    exe: PathBuf,
    config: PathBuf,
    endpoint: String,
}

impl Instance {
    pub(super) fn log(&self, server: &Server) -> PathBuf {
        server
            .cfg
            .log_dir
            .join(format!("serve-{}.log", self.launch))
    }

    fn publish(&mut self, path: &std::path::Path, pid: u32, birth: u64) -> io::Result<()> {
        self.pid = pid;
        self.birth = birth;
        let tmp = path.with_added_extension("tmp");
        let mut file = File::create(&tmp)?;
        file.write_all(&serde_json::to_vec(self)?)?;
        file.sync_all()?;
        fs::rename(tmp, path)?;
        #[cfg(target_os = "linux")]
        File::open(path.parent().unwrap())?.sync_all()?;
        Ok(())
    }

    fn start(server: &Server) -> Result<Self> {
        let id = Ulid::generate();
        let mut instance = Self {
            launch: id.to_string(),
            pid: 0,
            birth: 0,
            exe: server.cfg.exe.canonicalize()?,
            config: server.cfg.config.clone(),
            endpoint: server.url.clone(),
        };
        fs::create_dir_all(&server.cfg.log_dir)?;
        let log = File::create_new(instance.log(server))?;
        // Basalt locates its bundled virtual environment relative to argv[0].
        // Its mixed separators do not work under the Win32 verbatim prefix.
        let exe = PathBuf::from(eliot_core::display_path(
            instance.exe.to_str().ok_or("invalid executable path")?,
        ));
        let cwd = exe
            .parent()
            .and_then(|p| p.parent())
            .ok_or("expected a Basalt bin directory")?;
        let path = server.record();
        // A crash before durable publication must leave no running server.
        #[cfg(windows)]
        background_job::launch(
            id,
            &exe,
            &[
                "serve".as_ref(),
                "--config".as_ref(),
                eliot_core::display_path(server.cfg.config.to_str().ok_or("invalid config path")?)
                    .as_ref(),
            ],
            cwd,
            log,
            |pid, birth| instance.publish(&path, pid, birth),
        )?;
        #[cfg(target_os = "linux")]
        {
            use std::process::Stdio;
            #[expect(
                clippy::disallowed_types,
                clippy::disallowed_methods,
                reason = "The extension gates its own exec on durable process identity."
            )]
            let mut child = std::process::Command::new(std::env::current_exe()?)
                .arg("--exec-basalt")
                .arg(&exe)
                .arg(&instance.config)
                .env("SWARM_LOCAL_LAUNCH", &instance.launch)
                .current_dir(cwd)
                .stdin(Stdio::piped())
                .stdout(log.try_clone()?)
                .stderr(log)
                .spawn()?;
            let pid = child.id();
            instance.publish(&path, pid, read_linux_process_stat(pid)?.start_ticks)?;
            child.stdin.take().unwrap().write_all(&[1])?;
        }
        Ok(instance)
    }

    pub(super) fn owned(&self, server: &Server) -> Result<bool> {
        Ok(self.config == server.cfg.config
            && self.endpoint == server.url
            && self.exe == server.cfg.exe.canonicalize()?
            && recorded_process_alive(self.pid, self.birth)?)
    }

    fn stop(&self) -> Result<()> {
        #[cfg(windows)]
        background_job::stop(Ulid::from_string(&self.launch)?, self.pid, self.birth)?;
        #[cfg(target_os = "linux")]
        linux_stop(self)?;
        Ok(())
    }
}

impl Server {
    fn record(&self) -> PathBuf {
        self.cfg.config.with_added_extension("swarm-local.json")
    }

    pub(super) fn readback(&self) -> Result<Option<Instance>> {
        match fs::read(self.record()) {
            Ok(bytes) => {
                let record: Instance = serde_json::from_slice(&bytes)?;
                Ulid::from_string(&record.launch)?;
                Ok(Some(record))
            }
            Err(e) if e.kind() == io::ErrorKind::NotFound => Ok(None),
            Err(e) => Err(e.into()),
        }
    }

    pub(super) async fn control(&self, action: Action) -> Result<u8> {
        if eliot_client::inherited_non_owner_context() {
            return Err("server lifecycle requires the local owner".into());
        }
        let lock = File::options()
            .create(true)
            .truncate(false)
            .write(true)
            .open(self.record().with_added_extension("lock"))?;
        lock.try_lock()
            .map_err(|_| "another lifecycle operation is in progress")?;
        let mut existing = self.readback()?;
        if matches!(action, Action::Down | Action::Restart) {
            let current = existing
                .take()
                .ok_or("no ownership record for this Basalt instance")?;
            if !current.owned(self)? {
                return Err("ownership unproven: configuration, PID or birth changed".into());
            }
            current.stop()?;
            fs::remove_file(self.record())?;
            println!("stopped {} PID {}", current.launch, current.pid);
            if matches!(action, Action::Down) {
                return Ok(0);
            }
        }
        let current = match existing {
            Some(record) if record.owned(self)? => record,
            Some(record) if recorded_process_alive(record.pid, record.birth)? => {
                return Err("live launch belongs to a different configuration".into());
            }
            _ => {
                // A failed /health response says nothing about whether the port is owned.
                let listener = std::net::TcpListener::bind(self.address)
                    .map_err(|e| format!("no ownership of {}: {e}", self.address))?;
                drop(listener);
                Instance::start(self)?
            }
        };
        println!(
            "launch {} PID {} log {}",
            current.launch,
            current.pid,
            current.log(self).display()
        );
        drop(lock);
        let start = Instant::now();
        loop {
            if !current.owned(self)? {
                return Err("recorded launch exited or changed, inspect its log".into());
            }
            if matches!(action, Action::Up { no_wait: true }) {
                return Ok(0);
            }
            let (state, _) = self.health().await;
            if matches!(state, "ready" | "unloaded") && current.owned(self)? {
                println!("{} {state}", self.url);
                return Ok(0);
            }
            if start.elapsed() >= Duration::from_secs(self.cfg.load_timeout_s) {
                return Err(format!("{} still {state}, inspect doctor", self.url).into());
            }
            tokio::time::sleep_until(tokio::time::Instant::now() + Duration::from_millis(500))
                .await;
        }
    }
}

#[cfg(target_os = "linux")]
#[allow(unsafe_code, reason = "Create an isolated session for the gated exec.")]
pub(super) fn linux_exec() -> Result<()> {
    use std::{io::Read, os::unix::process::CommandExt};
    let mut args = std::env::args_os().skip(1);
    if args.next().as_deref() != Some("--exec-basalt".as_ref()) {
        return Ok(());
    }
    let mut gate = [0];
    io::stdin().read_exact(&mut gate)?;
    // SAFETY: setsid affects only this new child. EOF before publication aborts the exec.
    if gate != [1] || unsafe { libc::setsid() } < 0 {
        return Err("launch gate failed".into());
    }
    #[expect(
        clippy::disallowed_types,
        clippy::disallowed_methods,
        reason = "Replace the gated child with the configured Basalt server, retaining PID and birth."
    )]
    let error = std::process::Command::new(args.next().ok_or("missing executable")?)
        .args(["serve", "--config"])
        .arg(args.next().ok_or("missing config")?)
        .exec();
    Err(error.into())
}

#[cfg(target_os = "linux")]
#[allow(
    unsafe_code,
    reason = "Signal a validated session through its pinned pidfd, never a numeric process group."
)]
fn linux_stop(instance: &Instance) -> Result<()> {
    use std::os::fd::{AsRawFd, FromRawFd, OwnedFd};
    let pid = instance.pid;
    // SAFETY: pidfd_open returns a new descriptor on success and retains no pointers.
    let fd = unsafe { libc::syscall(libc::SYS_pidfd_open, pid, 0) };
    if fd < 0 {
        return Err(io::Error::last_os_error().into());
    }
    let fd = unsafe { OwnedFd::from_raw_fd(fd as i32) };
    let stat = read_linux_process_stat(pid)?;
    let tag = format!("SWARM_LOCAL_LAUNCH={}", instance.launch);
    if stat.pgid as u32 != pid
        || stat.start_ticks != instance.birth
        || !fs::read(format!("/proc/{pid}/environ"))?
            .split(|b| *b == 0)
            .any(|s| s == tag.as_bytes())
    {
        return Err("recorded group identity changed".into());
    }
    // SAFETY: the descriptor pins the checked leader. Older kernels reject this flag.
    if unsafe {
        libc::syscall(
            libc::SYS_pidfd_send_signal,
            fd.as_raw_fd(),
            libc::SIGKILL,
            std::ptr::null::<libc::siginfo_t>(),
            libc::PIDFD_SIGNAL_PROCESS_GROUP,
        )
    } < 0
    {
        return Err(io::Error::last_os_error().into());
    }
    for _ in 0..100 {
        if !recorded_process_alive(pid, instance.birth)? {
            return Ok(());
        }
        std::thread::sleep(Duration::from_millis(50));
    }
    Err("server exit unconfirmed".into())
}
