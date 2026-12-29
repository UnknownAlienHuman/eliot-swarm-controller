use eliot_core::ErrorCode;
use eliot_core::{Error, FailureOrigin, Result};
use eliot_plugin::sync::LockExt;
use std::process::ExitStatus;
use std::sync::{Arc, Mutex, Weak};
#[cfg(any(windows, target_os = "linux"))]
use std::time::Duration;
#[expect(
    clippy::disallowed_types,
    reason = "The custody module accepts Tokio commands and owns their platform process families."
)]
use tokio::process::Command;
use tokio::process::{Child, ChildStderr, ChildStdin, ChildStdout};
use tokio::sync::Notify;

/// How strongly the operating system contains this child family.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum CustodyGuarantee {
    /// Windows Job Object assignment occurs before the suspended child resumes.
    #[cfg(windows)]
    Exact,
    /// Unix process groups contain ordinary descendants but can be escaped.
    #[cfg(unix)]
    Degraded,
    /// No exact process identity is available for a safe group signal.
    #[cfg(not(windows))]
    Unknown,
}

/// A process started inside the platform's scoped child custody.
pub struct OwnedChild {
    // Drop the owning Job first: terminate the family and invalidate its shared
    // query handle before Tokio releases the process handle.
    #[cfg(windows)]
    windows: WindowsChild,
    #[cfg(unix)]
    child: UnixChild,
    #[cfg(not(any(windows, unix)))]
    child: Child,
    #[cfg(unix)]
    identity: Option<super::unix::ProcessGroupIdentity>,
    #[cfg(target_os = "linux")]
    detached_runtime: bool,
    observation: std::sync::Mutex<Option<super::CustodyObserver>>,
    // Keep membership discoverable until the owning Job or group is released.
    local_custody: Option<Arc<LiveAgentCustody>>,
}

#[cfg(unix)]
enum UnixChild {
    Owned(Child),
    #[cfg(target_os = "linux")]
    Runtime(super::unix::runtime::DetachedProcess),
}

#[cfg(windows)]
enum WindowsChild {
    Owned {
        job: super::windows::Job,
        child: Box<Child>,
    },
    Runtime {
        job_name: String,
        process: super::windows::runtime::DetachedProcess,
    },
}

#[cfg(target_os = "linux")]
pub(crate) use super::unix::LocalPeer;
#[cfg(target_os = "linux")]
use super::unix::ProcessGroupIdentity as Membership;
#[cfg(windows)]
use super::windows::JobMembership as Membership;
#[cfg(windows)]
pub(crate) use super::windows::LocalPeer;
#[cfg(not(any(windows, target_os = "linux")))]
pub(crate) struct LocalPeer;
#[cfg(not(any(windows, target_os = "linux")))]
type Membership = ();

struct LiveAgentCustody {
    agent: String,
    membership: Membership,
    #[cfg(windows)]
    runtime: Option<(String, super::windows::runtime::DetachedProcess)>,
    #[cfg(target_os = "linux")]
    detached_runtime: bool,
}

/// A daemon-local view of owned Agent generations, independent of sampled
/// process records, control credentials, and other daemons' Jobs or groups.
#[derive(Default)]
pub(crate) struct AgentCustodies {
    state: Mutex<CustodyState>,
    started: Notify,
}

#[derive(Default)]
struct CustodyState {
    starting: usize,
    agents: Vec<Weak<LiveAgentCustody>>,
}

struct CustodyStart<'a>(&'a AgentCustodies);

impl Drop for CustodyStart<'_> {
    fn drop(&mut self) {
        let mut state = self.0.state.lock_recover();
        state.starting -= 1;
        if state.starting == 0 {
            self.0.started.notify_waiters();
        }
    }
}

impl AgentCustodies {
    #[cfg(windows)]
    pub(crate) fn detached_runtime(
        &self,
        job_name: &str,
        identity: &eliot_core::ProcessIdentity,
    ) -> Option<super::windows::runtime::DetachedProcess> {
        self.state
            .lock_recover()
            .agents
            .iter()
            .filter_map(Weak::upgrade)
            .find_map(|custody| {
                let (name, process) = custody.runtime.as_ref()?;
                (name == job_name && process.identity() == identity).then(|| process.clone())
            })
    }

    #[cfg(target_os = "linux")]
    pub(crate) fn restart_groups(&self) -> Vec<super::unix::ProcessGroupIdentity> {
        self.state
            .lock_recover()
            .agents
            .iter()
            .filter_map(Weak::upgrade)
            .filter(|agent| !agent.detached_runtime)
            .map(|agent| agent.membership)
            .collect()
    }

    pub(crate) fn spawn(
        &self,
        agent: &str,
        spawn: impl FnOnce() -> std::result::Result<OwnedChild, AgentSpawnError>,
    ) -> std::result::Result<OwnedChild, AgentSpawnError> {
        // A peer accepted while spawn is in flight must wait for registration.
        // Keep only that publication fence while creating the process.
        self.state.lock_recover().starting += 1;
        let _start = CustodyStart(self);
        let child = spawn()?;
        self.register(agent, child)
    }

    pub(crate) fn register(
        &self,
        agent: &str,
        mut child: OwnedChild,
    ) -> std::result::Result<OwnedChild, AgentSpawnError> {
        #[cfg(windows)]
        let membership = match &child.windows {
            WindowsChild::Owned { job, .. } => job.membership(),
            WindowsChild::Runtime { job_name, .. } => Ok(Membership::runtime(job_name.clone())),
        };
        #[cfg(target_os = "linux")]
        let membership = child.identity.ok_or_else(|| {
            Error::new(
                ErrorCode::ProcessCustodyUnknown,
                "cannot read the Agent plugin's process-group identity",
            )
        });
        #[cfg(not(any(windows, target_os = "linux")))]
        let membership = Ok(());
        let membership = match membership {
            Ok(membership) => membership,
            Err(error) => {
                // The plugin has not been initialized. Stop the direct child
                // and drop its custody, while retaining startup uncertainty.
                let _ = child.terminate();
                return Err(AgentSpawnError::Uncertain(
                    error.with_where("swarm.start.agent_custody"),
                ));
            }
        };
        let custody = Arc::new(LiveAgentCustody {
            agent: agent.to_owned(),
            membership,
            #[cfg(windows)]
            runtime: match &child.windows {
                WindowsChild::Runtime { job_name, process } => {
                    Some((job_name.clone(), process.clone()))
                }
                WindowsChild::Owned { .. } => None,
            },
            #[cfg(target_os = "linux")]
            detached_runtime: child.detached_runtime,
        });
        {
            let mut state = self.state.lock_recover();
            state.agents.retain(|agent| agent.strong_count() != 0);
            state.agents.push(Arc::downgrade(&custody));
        }
        child.local_custody = Some(custody);
        Ok(child)
    }

    pub(crate) async fn authorize_owner(
        &self,
        peer: Option<LocalPeer>,
    ) -> Result<Option<LocalPeer>> {
        let agents = loop {
            let registered = self.started.notified();
            let snapshot = {
                let mut state = self.state.lock_recover();
                (state.starting == 0).then(|| {
                    state.agents.retain(|agent| agent.strong_count() != 0);
                    state
                        .agents
                        .iter()
                        .filter_map(Weak::upgrade)
                        .collect::<Vec<_>>()
                })
            };
            if let Some(snapshot) = snapshot {
                break snapshot;
            }
            registered.await;
        };

        #[cfg(windows)]
        if agents.is_empty() {
            return Ok(peer);
        }
        let peer = peer.ok_or_else(|| owner_peer_unknown("owner.peer.capture"))?;

        #[cfg(any(windows, target_os = "linux"))]
        {
            let process = peer
                .inspect(!agents.is_empty())
                .map_err(|_| owner_peer_unknown("owner.peer.inspect"))?;
            #[cfg(windows)]
            if process.outside_all_jobs() {
                // A detached Runtime can close its Job before its registration
                // drains. The kernel's negative result already excludes every
                // Agent Job for this pinned client, even during that teardown.
                process
                    .verify()
                    .map_err(|_| owner_peer_unknown("owner.peer.inspect"))?;
                return Ok(Some(process));
            }
            let mut unknown = None;
            for agent in agents {
                match agent.membership.contains(&process) {
                    Ok(true) => {
                        return Err(Error::new(
                            ErrorCode::NotAllowed,
                            format!(
                                "This client runs inside Agent {}; use the Agent-scoped Swarm tool.",
                                agent.agent
                            ),
                        ));
                    }
                    Ok(false) => {}
                    Err(error) => {
                        // A closed owned query handle means the owning Job was
                        // dropped (terminate-then-close in Job::drop); its
                        // kill-on-close members are dead, so a live peer cannot
                        // be a member. Skip that agent instead of vetoing Owner
                        // verification while other agents still drain.
                        if error.failure_where.as_deref() == Some("owner.peer.job_closed") {
                            continue;
                        }
                        unknown.get_or_insert(error);
                    }
                }
            }
            if let Some(error) = unknown {
                return Err(owner_peer_unknown(
                    error
                        .failure_where
                        .as_deref()
                        .unwrap_or("owner.peer.membership"),
                ));
            }
            process
                .verify()
                .map_err(|_| owner_peer_unknown("owner.peer.inspect"))?;
            #[cfg(target_os = "linux")]
            let process = process.into_peer();
            Ok(Some(process))
        }
        #[cfg(not(any(windows, target_os = "linux")))]
        {
            let _ = (agents, peer);
            Err(owner_peer_unknown("owner.peer.membership"))
        }
    }
}

fn owner_peer_unknown(location: &str) -> Error {
    Error::new(
        ErrorCode::NotAllowed,
        "The daemon could not verify this local client process; Owner access was refused.",
    )
    .with_where(location)
}

/// Whether an unsuccessful spawn ever returned an OS child. A suspended
/// child's cleanup failure must not be confused with refusal before spawn.
#[derive(Debug)]
pub enum AgentSpawnError {
    NotSpawned(Error),
    ProgramUnrunnable(Error),
    Uncertain(Error),
}

impl AgentSpawnError {
    pub fn into_error(self) -> Error {
        match self {
            Self::NotSpawned(error) | Self::ProgramUnrunnable(error) | Self::Uncertain(error) => {
                error
            }
        }
    }
}

impl OwnedChild {
    /// Wait on the registered custody without borrowing the child across an
    /// await. Stop remains free to terminate and reap it. The normal exit
    /// path still has to certify closure, drain sources and collect status.
    pub(crate) fn family_exit_wait(&self) -> impl Future<Output = Result<()>> + use<> {
        let custody = self.local_custody.clone();
        async move {
            let custody = custody.ok_or_else(|| {
                Error::new(
                    ErrorCode::ProcessCustodyUnproven,
                    "Task process has no registered custody",
                )
            })?;
            #[cfg(windows)]
            {
                // A detached root runs outside its native Job.
                if let Some((_, mut root)) = custody.runtime.clone() {
                    root.wait().await?;
                }
                custody.membership.wait_empty().await
            }
            #[cfg(target_os = "linux")]
            {
                custody
                    .membership
                    .wait_empty(custody.detached_runtime)
                    .await
            }
            #[cfg(not(any(windows, target_os = "linux")))]
            {
                let _ = custody;
                Err(Error::new(
                    ErrorCode::PlatformUnsupported,
                    "Task family wait unsupported",
                ))
            }
        }
    }

    #[cfg(target_os = "linux")]
    pub(crate) fn detached_runtime(
        identity: eliot_core::ProcessIdentity,
        _job_name: String,
    ) -> Result<Self> {
        let process = super::unix::runtime::DetachedProcess::open(identity.clone())?;
        let group = super::unix::capture_process_group_identity(identity.pid)?;
        if group.start_ticks != identity.start_time {
            return Err(Error::new(
                ErrorCode::ProcessIdentity,
                "detached Runtime birth identity or process-group leadership changed while opening custody",
            ));
        }
        Ok(Self {
            child: UnixChild::Runtime(process),
            identity: Some(group),
            detached_runtime: true,
            observation: std::sync::Mutex::new(None),
            local_custody: None,
        })
    }

    #[cfg(windows)]
    pub(crate) fn detached_runtime(
        process: super::windows::runtime::DetachedProcess,
        job_name: String,
    ) -> Self {
        Self {
            windows: WindowsChild::Runtime { job_name, process },
            observation: std::sync::Mutex::new(None),
            local_custody: None,
        }
    }

    pub(crate) fn is_detached_runtime(&self) -> bool {
        #[cfg(windows)]
        {
            matches!(self.windows, WindowsChild::Runtime { .. })
        }
        #[cfg(target_os = "linux")]
        {
            self.detached_runtime
        }
        #[cfg(not(any(windows, target_os = "linux")))]
        {
            false
        }
    }

    /// The owned root process ID while it is unreaped.
    pub(crate) fn pid(&self) -> Option<u32> {
        #[cfg(windows)]
        return match &self.windows {
            WindowsChild::Owned { child, .. } => child.id(),
            WindowsChild::Runtime { process, .. } => Some(process.identity().pid),
        };
        #[cfg(unix)]
        match &self.child {
            UnixChild::Owned(child) => child.id(),
            #[cfg(target_os = "linux")]
            UnixChild::Runtime(process) => Some(process.identity().pid),
        }
        #[cfg(not(any(windows, unix)))]
        self.child.id()
    }

    #[cfg(windows)]
    pub(crate) fn resolved_executable_path(&self) -> Option<String> {
        match &self.windows {
            WindowsChild::Owned { child, .. } => child
                .raw_handle()
                .and_then(super::windows::process_image_path),
            WindowsChild::Runtime { .. } => None,
        }
    }

    /// Read the exact root process birth identity while the child handle and
    /// its platform custody remain owned by this daemon.
    pub(crate) fn root_process_identity(&self) -> Result<eliot_core::ProcessIdentity> {
        let pid = self.pid().ok_or_else(|| {
            Error::new(
                ErrorCode::ProcessIdentity,
                "owned plugin child has no live process ID",
            )
        })?;
        // Retained custody still requires an unreaped child.
        #[cfg(not(windows))]
        let _ = pid;
        #[cfg(target_os = "linux")]
        {
            self.linux_root_identity().ok_or_else(|| {
                Error::new(
                    ErrorCode::ProcessIdentity,
                    "owned plugin process group identity is unavailable",
                )
            })
        }
        #[cfg(windows)]
        {
            if let WindowsChild::Runtime { process, .. } = &self.windows {
                return Ok(process.identity().clone());
            }
            Ok(eliot_core::ProcessIdentity {
                pid,
                host_boot_id: super::windows::legacy_host_boot_id().to_owned(),
                start_time: super::windows::process_start_time(pid)?,
            })
        }
        #[cfg(not(any(target_os = "linux", windows)))]
        {
            Err(Error::new(
                ErrorCode::ProcessIdentityUnsupported,
                "exact plugin process birth identity is unsupported on this platform",
            ))
        }
    }

    #[cfg(target_os = "linux")]
    pub(crate) fn linux_root_identity(&self) -> Option<eliot_core::ProcessIdentity> {
        if self.detached_runtime
            && let UnixChild::Runtime(process) = &self.child
        {
            return Some(process.identity().clone());
        }
        self.identity?.identity().ok()
    }

    /// Capture observation authority while the exact leader identity is owned.
    pub fn observer(&self) -> Result<super::CustodyObserver> {
        let mut retained = self.observation.lock_recover();
        if let Some(observer) = retained.as_ref() {
            return Ok(observer.clone());
        }
        #[cfg(windows)]
        {
            let os = match &self.windows {
                WindowsChild::Owned { job, child } => {
                    let pid = child.id().ok_or_else(|| {
                        Error::new(
                            ErrorCode::ProcessIdentity,
                            "owned child has no live process id",
                        )
                    })?;
                    job.observer(pid)?
                }
                WindowsChild::Runtime { job_name, process } => {
                    super::windows::ProcessObserver::runtime(
                        process.identity().clone(),
                        job_name.clone(),
                    )
                }
            };
            let observer = super::CustodyObserver::new(os);
            *retained = Some(observer.clone());
            Ok(observer)
        }
        #[cfg(unix)]
        {
            let identity = self.identity.ok_or_else(|| {
                #[cfg(target_os = "linux")]
                {
                    Error::new(
                        ErrorCode::ProcessCustodyUnknown,
                        "owned process-group identity is unavailable",
                    )
                }
                #[cfg(not(target_os = "linux"))]
                {
                    Error::new(
                        ErrorCode::Unsupported,
                        "process observation requires Linux boot and birth identity",
                    )
                }
            })?;
            #[cfg(target_os = "linux")]
            let runtime = match &self.child {
                UnixChild::Runtime(process) => Some(process.identity().clone()),
                UnixChild::Owned(_) => None,
            };
            #[cfg(target_os = "linux")]
            let platform = if let Some(root) = runtime {
                super::unix::ProcessObserver::with_root(identity, root)?
            } else {
                super::unix::ProcessObserver::new(identity)?
            };
            #[cfg(not(target_os = "linux"))]
            let platform = super::unix::ProcessObserver::new(identity)?;
            let observer = super::CustodyObserver::new(platform);
            *retained = Some(observer.clone());
            Ok(observer)
        }
        #[cfg(not(any(windows, unix)))]
        {
            Err(Error::new(
                ErrorCode::Unsupported,
                "process observation is unsupported",
            ))
        }
    }

    /// Nonblocking root-exit observation for select arbitration: true only
    /// when the leader exit was already observed. Linux never reaps here so
    /// the birth-checked group drain still runs before the reap; elsewhere
    /// the reaped status is cached by the child handle.
    pub fn try_observe_root_exit(&mut self) -> bool {
        #[cfg(target_os = "linux")]
        {
            self.try_wait_exit_unreaped().unwrap_or(false)
        }
        #[cfg(not(target_os = "linux"))]
        {
            self.try_wait().ok().flatten().is_some()
        }
    }

    #[cfg(not(target_os = "linux"))]
    pub(crate) fn try_root_exit_if_finished(&mut self) -> Option<eliot_core::ProcessExit> {
        let status = self.try_wait().ok()??;
        if let Some(observer) = self.observation.lock_recover().as_ref() {
            observer.record_root_exit(self.reported_exit_code(status));
        }
        Some(eliot_core::ProcessExit::from_code(
            self.reported_exit_code(status),
        ))
    }

    fn try_wait(&mut self) -> Result<Option<ExitStatus>> {
        #[cfg(windows)]
        let child = match &mut self.windows {
            WindowsChild::Owned { child, .. } => child,
            WindowsChild::Runtime { process, .. } => return process.try_wait(),
        };
        #[cfg(unix)]
        let child = match &mut self.child {
            UnixChild::Owned(child) => child,
            #[cfg(target_os = "linux")]
            UnixChild::Runtime(process) => {
                return Ok(if process.try_wait()? {
                    Some(unknown_exit_status())
                } else {
                    None
                });
            }
        };
        #[cfg(not(any(windows, unix)))]
        let child = &mut self.child;
        child
            .try_wait()
            .map_err(|error| io_error("inspect owned child", error))
    }

    /// Recheck a bounded close without waiting or giving up the Job/group.
    pub(crate) fn try_wait_closed(&mut self) -> Result<bool> {
        let Some(status) = self.try_wait()? else {
            return Ok(false);
        };
        self.record_exit(status);
        #[cfg(windows)]
        return self.family_empty();
        #[cfg(unix)]
        return self.observer()?.known_process_group_empty();
        #[cfg(not(any(windows, unix)))]
        Ok(false)
    }

    #[cfg(windows)]
    fn family_empty(&self) -> Result<bool> {
        match &self.windows {
            WindowsChild::Owned { job, .. } => job.is_empty(),
            WindowsChild::Runtime { job_name, process } => {
                Ok(process.try_wait()?.is_some() && super::windows::named_job_closed(job_name)?)
            }
        }
    }

    /// Separate from leader wait(): only Windows can prove exact family exit.
    /// `false` means the bounded wait expired, never that the family was killed.
    #[cfg(windows)]
    pub async fn wait_family_empty(&mut self, timeout: Duration) -> Result<bool> {
        let deadline = tokio::time::Instant::now() + timeout;
        loop {
            if self.family_empty()? {
                return Ok(true);
            }
            let now = tokio::time::Instant::now();
            if now >= deadline {
                return Ok(false);
            }
            #[expect(
                clippy::disallowed_methods,
                reason = "This bounded wait is owned by the surrounding operation."
            )]
            tokio::time::sleep((deadline - now).min(Duration::from_millis(10))).await;
        }
    }

    /// Observe the Linux direct child exit without reaping its birth-checked
    /// group leader. Call `wait()` only after the retained group is settled.
    #[cfg(target_os = "linux")]
    pub async fn wait_exit_unreaped(&mut self) -> Result<()> {
        loop {
            if self.try_wait_exit_unreaped()? {
                return Ok(());
            }
            #[expect(
                clippy::disallowed_methods,
                reason = "This bounded wait is owned by the surrounding operation."
            )]
            tokio::time::sleep(Duration::from_millis(10)).await;
        }
    }

    /// Nonblocking, non-reaping Linux exit observation for timeout arbitration.
    #[cfg(target_os = "linux")]
    pub fn try_wait_exit_unreaped(&self) -> Result<bool> {
        if self.detached_runtime
            && let UnixChild::Runtime(process) = &self.child
        {
            return process.try_wait();
        }
        let identity = self.identity.ok_or_else(|| {
            Error::new(
                ErrorCode::ProcessCustodyUnknown,
                "owned process-group identity is unavailable",
            )
        })?;
        super::unix::process_group_leader_exited_unreaped(&identity)
    }

    /// Wait until the retained exited leader is the only process in its group.
    /// Reaping it is deliberately left to the existing `wait()` method.
    #[cfg(target_os = "linux")]
    pub async fn wait_group_empty_except_leader(&self, timeout: Duration) -> Result<bool> {
        let identity = self.identity.ok_or_else(|| {
            Error::new(
                ErrorCode::ProcessCustodyUnknown,
                "owned process-group identity is unavailable",
            )
        })?;
        let deadline = tokio::time::Instant::now() + timeout;
        loop {
            if super::unix::process_group_empty_except_leader(&identity)? {
                return Ok(true);
            }
            let now = tokio::time::Instant::now();
            if now >= deadline {
                return Ok(false);
            }
            #[expect(
                clippy::disallowed_methods,
                reason = "This bounded wait is owned by the surrounding operation."
            )]
            tokio::time::sleep((deadline - now).min(Duration::from_millis(50))).await;
        }
    }

    /// Start the configured command under a Windows Job or a new Unix group.
    /// Configure Tokio's stdin/stdout/stderr as piped before passing the command.
    #[expect(
        clippy::disallowed_types,
        reason = "This entry point moves a configured child command into platform custody."
    )]
    pub fn spawn(command: Command) -> Result<Self> {
        Self::spawn_report(command).map_err(AgentSpawnError::into_error)
    }

    /// Preserve whether the OS refused to start the process or setup failed
    /// after a child had already been created.
    #[expect(
        clippy::disallowed_types,
        reason = "This entry point preserves spawn versus post-creation custody outcomes."
    )]
    pub(crate) fn spawn_report(command: Command) -> std::result::Result<Self, AgentSpawnError> {
        Self::spawn_with_policy(command, false)
    }

    /// Start a read-only Git leaf with child-process creation fenced before exec.
    /// The caller must select the actual executable, not a launcher requiring children.
    #[expect(
        clippy::disallowed_types,
        reason = "This entry point applies leaf restrictions before admitting a Git child."
    )]
    pub fn spawn_leaf(command: Command) -> Result<Self> {
        #[cfg(windows)]
        {
            // Build the leaf fence first: only its failure means the verified
            // restrictions are unavailable. A later spawn failure keeps the
            // true OS error (for example the working-directory limit) instead
            // of blaming the fence.
            let job = super::windows::Job::new_leaf().map_err(|_| {
                Error::new(
                    ErrorCode::GitLeafFenceUnavailable,
                    "cannot start process with verified leaf restrictions",
                )
            })?;
            Self::spawn_in_job(command, job).map_err(AgentSpawnError::into_error)
        }
        #[cfg(unix)]
        {
            let command = super::unix::prepare_leaf_command(command)?;
            Self::spawn_with_policy(command, true).map_err(|_| {
                Error::new(
                    ErrorCode::GitLeafFenceUnavailable,
                    "cannot start process with verified leaf restrictions",
                )
            })
        }
        #[cfg(not(any(windows, unix)))]
        {
            let _ = command;
            Err(Error::new(
                ErrorCode::GitLeafFenceUnavailable,
                "leaf process restrictions are not verified on this platform",
            ))
        }
    }

    /// Start one Agent generation's plugin in custody that a later daemon can
    /// check after replacement: a Job named from the Store custody namespace on
    /// Windows, or a Unix group whose recorded leader identifies it.
    #[expect(
        clippy::disallowed_types,
        reason = "This entry point binds the plugin child to the Agent generation's custody."
    )]
    pub fn spawn_agent(
        command: Command,
        namespace: &str,
        agent: &str,
        generation: i64,
    ) -> std::result::Result<Self, AgentSpawnError> {
        #[cfg(windows)]
        {
            let name = agent_custody_name(namespace, agent, generation);
            Self::spawn_in_job(
                command,
                super::windows::Job::new_named_kill_on_close(&name)
                    .map_err(AgentSpawnError::NotSpawned)?,
            )
        }
        #[cfg(not(windows))]
        {
            let _ = (namespace, agent, generation);
            Self::spawn_report(command)
        }
    }

    #[cfg(windows)]
    #[expect(
        clippy::disallowed_types,
        reason = "This Windows helper starts a child inside the selected Job object."
    )]
    fn spawn_in_job(
        command: Command,
        job: super::windows::Job,
    ) -> std::result::Result<Self, AgentSpawnError> {
        let mut command = command;
        let child = spawn_windows_job_child(&mut command, &job)?;
        Ok(Self::from_job_child(child, job, None))
    }

    #[cfg(windows)]
    #[expect(
        clippy::disallowed_types,
        reason = "This Windows entry point records identity for a named integration child Job."
    )]
    pub(crate) async fn spawn_integration(
        mut command: Command,
        scratch_id: &str,
        record: impl AsyncFnOnce(&eliot_core::ProcessIdentity) -> Result<()>,
    ) -> std::result::Result<Self, AgentSpawnError> {
        let name = agent_custody_name("integration", scratch_id, 1);
        let job = super::windows::Job::new_named_kill_on_close(&name)
            .map_err(AgentSpawnError::NotSpawned)?;
        // The kill-on-close Job owns the suspended child across the receipt
        // wait. Neither cancellation nor an unconfirmed write may resume it.
        let child = spawn_suspended(&mut command, &job)?;
        let recorded = async {
            let pid = child.id().ok_or_else(|| {
                Error::new(
                    ErrorCode::ProcessIdentity,
                    "suspended integration child has no process id",
                )
            })?;
            record(&eliot_core::ProcessIdentity {
                pid,
                host_boot_id: super::windows::legacy_host_boot_id().to_owned(),
                start_time: super::windows::process_start_time(pid)?,
            })
            .await
        }
        .await;
        if let Err(error) = recorded {
            let _ = job.terminate();
            return Err(AgentSpawnError::Uncertain(error));
        }
        // Job observation requires a live root. A check can leave a child
        // behind and exit before the supervisor gets its first poll.
        let observer = child.id().and_then(|pid| job.observer(pid).ok());
        resume_child(&job, &child)?;
        Ok(Self::from_job_child(child, job, observer))
    }

    #[cfg(windows)]
    fn from_job_child(
        child: Child,
        job: super::windows::Job,
        observer: Option<super::windows::ProcessObserver>,
    ) -> Self {
        Self {
            windows: WindowsChild::Owned {
                job,
                child: Box::new(child),
            },
            observation: Mutex::new(observer.map(super::CustodyObserver::new)),
            local_custody: None,
        }
    }

    #[expect(
        clippy::disallowed_types,
        reason = "This platform helper selects the custody policy for the configured child."
    )]
    fn spawn_with_policy(
        command: Command,
        leaf: bool,
    ) -> std::result::Result<Self, AgentSpawnError> {
        #[cfg(windows)]
        {
            let job = if leaf {
                super::windows::Job::new_leaf()
            } else {
                super::windows::Job::new_kill_on_close()
            }
            .map_err(AgentSpawnError::NotSpawned)?;
            Self::spawn_in_job(command, job)
        }

        #[cfg(unix)]
        {
            let _ = leaf;
            let mut command = command;
            #[cfg(target_os = "linux")]
            let group = super::unix::worker_group();
            #[cfg(not(target_os = "linux"))]
            let group = 0;
            command.process_group(group);
            let child = command
                .spawn()
                .map_err(|error| spawn_io_error("spawn process-group child", error))?;
            let identity = child
                .id()
                .and_then(|pid| super::unix::capture_child_identity(pid, group).ok());
            Ok(Self {
                child: UnixChild::Owned(child),
                identity,
                #[cfg(target_os = "linux")]
                detached_runtime: false,
                observation: std::sync::Mutex::new(None),
                local_custody: None,
            })
        }

        #[cfg(not(any(windows, unix)))]
        {
            let _ = (command, leaf);
            Err(AgentSpawnError::NotSpawned(Error::new(
                ErrorCode::PlatformUnsupported,
                "owned child custody is implemented for Windows and Unix",
            )))
        }
    }

    pub fn guarantee(&self) -> CustodyGuarantee {
        #[cfg(windows)]
        {
            CustodyGuarantee::Exact
        }
        #[cfg(unix)]
        {
            if self.identity.is_some() || self.detached_runtime {
                CustodyGuarantee::Degraded
            } else {
                CustodyGuarantee::Unknown
            }
        }
        #[cfg(not(any(windows, unix)))]
        {
            CustodyGuarantee::Unknown
        }
    }

    /// Terminate the exact Windows Job or best-effort Unix process group.
    pub fn terminate(&self) -> Result<()> {
        #[cfg(windows)]
        {
            match &self.windows {
                WindowsChild::Owned { job, .. } => job.terminate(),
                WindowsChild::Runtime { process, job_name } => process.terminate(job_name),
            }
        }
        #[cfg(unix)]
        {
            if self.detached_runtime
                && let UnixChild::Runtime(process) = &self.child
            {
                return process.terminate();
            }
            match self.identity.as_ref() {
                Some(identity) => super::unix::terminate_process_group(identity),
                None => Err(Error::new(
                    ErrorCode::ProcessCustodyUnknown,
                    "spawned child birth identity is unavailable; no signal was sent",
                )),
            }
        }
        #[cfg(not(any(windows, unix)))]
        {
            Err(Error::new(
                ErrorCode::PlatformUnsupported,
                "owned child termination is unsupported on this platform",
            ))
        }
    }

    pub async fn wait(&mut self) -> Result<ExitStatus> {
        #[cfg(windows)]
        let status = match &mut self.windows {
            WindowsChild::Owned { child, .. } => child
                .wait()
                .await
                .map_err(|error| io_error("wait for owned child", error))?,
            WindowsChild::Runtime { process, .. } => process.wait().await?,
        };
        #[cfg(unix)]
        let status = match &mut self.child {
            UnixChild::Owned(child) => child
                .wait()
                .await
                .map_err(|error| io_error("wait for owned child", error))?,
            #[cfg(target_os = "linux")]
            UnixChild::Runtime(process) => {
                process.wait().await?;
                unknown_exit_status()
            }
        };
        #[cfg(not(any(windows, unix)))]
        let status = self
            .child
            .wait()
            .await
            .map_err(|error| io_error("wait for owned child", error))?;
        self.record_exit(status);
        Ok(status)
    }

    fn record_exit(&mut self, status: ExitStatus) {
        if let Some(observer) = self.observation.lock_recover().as_ref() {
            observer.record_root_exit(self.reported_exit_code(status));
        }
        #[cfg(unix)]
        {
            // wait reaps the leader, after which its numeric PID/PGID may be
            // reused. Descendant custody remains degraded/unknown from here.
            if !self.detached_runtime {
                self.identity = None;
            }
        }
    }

    /// Exit codes are unavailable for a Runtime attached after daemon restart.
    /// Its remote wait protocol proves exit, but does not report a raw status.
    pub(crate) fn reported_exit_code(&self, status: ExitStatus) -> Option<i32> {
        #[cfg(target_os = "linux")]
        if self.detached_runtime {
            return None;
        }
        #[cfg(windows)]
        if matches!(self.windows, WindowsChild::Runtime { .. }) {
            return status.code();
        }
        status.code()
    }

    /// Bounded reap for the spontaneous-exit path. A failed exit observation
    /// can leave the child live (`/proc` loss also defeats birth-checked
    /// termination), so an unbounded `wait()` would hang the actor before
    /// source settlement. A timeout reports `unknown` so the caller settles
    /// through the unknown-custody path instead of waiting indefinitely.
    #[cfg(target_os = "linux")]
    pub async fn wait_bounded(&mut self, timeout: Duration) -> Result<ExitStatus> {
        match tokio::time::timeout(timeout, self.wait()).await {
            Ok(status) => status,
            Err(_) => Err(Error::new(
                ErrorCode::Unknown,
                "bounded owned-child reap timed out",
            )),
        }
    }

    pub fn take_stdin(&mut self) -> Option<ChildStdin> {
        self.child_pipes()?.stdin.take()
    }

    pub fn take_stdout(&mut self) -> Option<ChildStdout> {
        self.child_pipes()?.stdout.take()
    }

    pub fn take_stderr(&mut self) -> Option<ChildStderr> {
        self.child_pipes()?.stderr.take()
    }

    fn child_pipes(&mut self) -> Option<&mut Child> {
        #[cfg(windows)]
        return match &mut self.windows {
            WindowsChild::Owned { child, .. } => Some(child.as_mut()),
            WindowsChild::Runtime { .. } => None,
        };
        #[cfg(unix)]
        match &mut self.child {
            UnixChild::Owned(child) => Some(child),
            #[cfg(target_os = "linux")]
            UnixChild::Runtime(_) => None,
        }
        #[cfg(not(any(windows, unix)))]
        Some(&mut self.child)
    }
}

#[cfg(windows)]
#[expect(
    clippy::disallowed_types,
    reason = "This Windows helper assigns the suspended child before resuming it."
)]
pub(super) fn spawn_windows_job_child(
    command: &mut Command,
    job: &super::windows::Job,
) -> std::result::Result<Child, AgentSpawnError> {
    let child = spawn_suspended(command, job)?;
    resume_child(job, &child)?;
    Ok(child)
}

#[cfg(windows)]
fn resume_child(
    job: &super::windows::Job,
    child: &Child,
) -> std::result::Result<(), AgentSpawnError> {
    let process = child.raw_handle().ok_or_else(|| {
        AgentSpawnError::Uncertain(Error::new(
            ErrorCode::ProcessHandleUnavailable,
            "suspended child lost its process handle",
        ))
    })?;
    job.resume_assigned(process)
        .map_err(AgentSpawnError::Uncertain)
}

#[cfg(windows)]
#[expect(
    clippy::disallowed_types,
    reason = "Assign the suspended Windows child to its Job before recording its identity."
)]
fn spawn_suspended(
    command: &mut Command,
    job: &super::windows::Job,
) -> std::result::Result<Child, AgentSpawnError> {
    use std::os::windows::process::CommandExt;
    use windows_sys::Win32::System::Threading::{CREATE_NO_WINDOW, CREATE_SUSPENDED};

    // Give the child a windowless console that its own tools can inherit.
    // DETACHED_PROCESS would leave those descendants without a console.
    command
        .as_std_mut()
        .creation_flags(CREATE_SUSPENDED | CREATE_NO_WINDOW);
    let mut child = command
        .spawn()
        .map_err(|error| spawn_io_error("spawn suspended child", error))?;
    let process = match child.raw_handle() {
        Some(process) => process,
        None => {
            let _ = child.start_kill();
            return Err(AgentSpawnError::Uncertain(Error::new(
                ErrorCode::ProcessHandleUnavailable,
                "Tokio did not expose the suspended child process handle",
            )));
        }
    };
    job.assign_suspended(process)
        .map_err(AgentSpawnError::Uncertain)?;
    Ok(child)
}

#[cfg(unix)]
impl Drop for OwnedChild {
    fn drop(&mut self) {
        // Best effort only: a child can escape its process group with setsid,
        // and Unix does not kill the group automatically when this owner exits.
        // Missing or stale identity is deliberately not converted to a PGID-only
        // kill; Drop cannot report its error, so guarantee() remains non-clean.
        #[cfg(target_os = "linux")]
        if self.detached_runtime {
            return;
        }
        if let Some(identity) = self.identity.as_ref() {
            let _ = super::unix::terminate_process_group(identity);
        }
    }
}

#[cfg(target_os = "linux")]
fn unknown_exit_status() -> ExitStatus {
    use std::os::unix::process::ExitStatusExt;
    // `reported_exit_code` prevents this placeholder from reaching Store or
    // protocol outcomes as a claimed successful exit code.
    ExitStatus::from_raw(0)
}

/// What a replacement daemon can establish about an earlier daemon's Agent
/// custody, read from the OS without holding the Store lock.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum RestartCustody {
    /// No custody member can still run; Unix cannot exclude escaped descendants.
    Closed {
        evidence: &'static str,
        orphan_possible: bool,
    },
    /// Closure is not proven, so the reservation stays; names the missing proof.
    Retained { missing: &'static str },
}

/// The result of terminating a TaskAttempt's recorded plugin process family.
/// This path is intentionally narrower than an Agent-generation stop: it
/// accepts only the identity and namespace committed by Task start custody.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub(crate) enum TaskCustodyTermination {
    AlreadyClosed,
    TerminatedAndClosed,
}

pub(crate) fn task_sender_boot() -> Option<String> {
    #[cfg(windows)]
    return super::windows::host_boot_id().map(|id| format!("windows-boot-id:{id}"));
    #[cfg(target_os = "linux")]
    return super::unix::host_boot_id().ok();
    #[cfg(not(any(windows, target_os = "linux")))]
    None
}

/// Only a *different host boot* proves a writer gone without a Runtime
/// receipt. A Workspace may predate several starts on the same Attempt.
pub(crate) fn previous_task_boot(start: &eliot_store::TaskRuntimeIntent) -> bool {
    let process = start.process_identity.as_ref();
    #[cfg(windows)]
    {
        let Some(current) = super::windows::host_boot_id() else {
            return false;
        };
        if let Some(boot) = &start.sender_boot {
            // A reset, wrap or unrecognized marker is not evidence of exit.
            return boot
                .strip_prefix("windows-boot-id:")
                .filter(|id| !id.starts_with(['+', '0']))
                .and_then(|id| id.parse::<u32>().ok())
                .is_some_and(|id| id < current);
        }
        // Legacy production samples span 3.41 s within one boot, and the
        // two clocks differ by ~0.35 s. Require both the legacy marker and
        // the actual process birth (or an upper bound on send) before boot.
        let boot_ms = |id: &str| {
            let ticks = id
                .strip_prefix("windows-boot-filetime-estimate:")
                .or_else(|| id.strip_prefix("windows-kernel-boot-filetime:"))?
                .parse()
                .ok()?;
            super::process_start_unix_ms(ticks)
        };
        let Some(boot) = boot_ms(super::windows::legacy_host_boot_id()) else {
            return false;
        };
        let earlier = |ms| ms > 0 && ms < boot - 10_000;
        let marker = process.or_else(|| start.workspace.as_ref()?.workspace_process.as_ref());
        marker
            .and_then(|p| boot_ms(&p.host_boot_id))
            .is_some_and(earlier)
            && process.map_or_else(
                || earlier(start.changed_at_ms),
                |p| super::process_start_unix_ms(p.start_time).is_some_and(earlier),
            )
    }
    #[cfg(target_os = "linux")]
    {
        use eliot_plugin::turn_readback::is_native_uuid;
        let Some(current) = task_sender_boot() else {
            return false;
        };
        let prior = start.sender_boot.as_deref().or_else(|| {
            if let Some(p) = process {
                if !super::unix::runtime::is_retained_runtime(p) {
                    return Some(p.host_boot_id.as_str());
                }
                if !super::unix::runtime::namespace_ended(p).unwrap_or(false) {
                    return None;
                }
            }
            let boot = super::process_start_unix_ms(0)?;
            let mutator = start.workspace.as_ref()?.workspace_process.as_ref()?;
            (0 < start.changed_at_ms && start.changed_at_ms < boot)
                .then_some(mutator.host_boot_id.as_str())
        });
        is_native_uuid(&current)
            && prior.is_some_and(|id| is_native_uuid(id) && !id.eq_ignore_ascii_case(&current))
    }
    #[cfg(not(any(windows, target_os = "linux")))]
    {
        let _ = process;
        false
    }
}

#[cfg(any(windows, target_os = "linux"))]
pub(crate) fn require_local_namespace(
    store: &eliot_store::Store,
    recorded: Option<&str>,
) -> Result<()> {
    if recorded != Some(store.custody_namespace()?.as_str()) {
        return Err(Error::new(
            ErrorCode::ProcessCustodyForeign,
            "Process custody belongs to another data-directory binding",
        ));
    }
    Ok(())
}

/// Prove or terminate a recorded TaskAttempt process family. Linux signals
/// only the birth-checked group whose recorded plugin leader is still present;
/// Windows validates the exact root identity in the named Job before killing
/// the Job. A reused, escaped, truncated, or otherwise ambiguous identity is
/// left untouched and returns Unknown.
pub(crate) fn terminate_recorded_task_custody(
    namespace: &str,
    scope_key: &str,
    generation: i64,
    identity: &eliot_core::ProcessIdentity,
) -> Result<TaskCustodyTermination> {
    if namespace.trim().is_empty()
        || scope_key.trim().is_empty()
        || scope_key.chars().any(char::is_control)
        || generation <= 0
        || identity.pid == 0
        || (cfg!(not(windows)) && identity.host_boot_id.trim().is_empty())
        || identity.start_time == 0
    {
        return Err(Error::new(
            ErrorCode::ProcessCustodyUnproven,
            "Task custody binding is incomplete",
        ));
    }
    let retained = eliot_store::RetainedGeneration {
        agent: scope_key.to_owned(),
        generation,
        custody_namespace: Some(namespace.to_owned()),
        processes: vec![eliot_store::RecordedProcess {
            identity: identity.clone(),
            role: "plugin".to_owned(),
            exited: false,
        }],
        processes_truncated: false,
    };
    match restart_custody(&retained)? {
        RestartCustody::Closed { .. } => return Ok(TaskCustodyTermination::AlreadyClosed),
        RestartCustody::Retained { .. } => {}
    }

    #[cfg(windows)]
    {
        let name = agent_custody_name(namespace, scope_key, generation);
        if !super::windows::terminate_named_task_job(&name, identity)? {
            // The Job may have closed between the first read and the
            // termination request. Re-read the exact recorded identity before
            // classifying it as already closed.
            return match restart_custody(&retained)? {
                RestartCustody::Closed { .. } => Ok(TaskCustodyTermination::AlreadyClosed),
                RestartCustody::Retained { .. } => Err(Error::new(
                    ErrorCode::ProcessCustodyUnproven,
                    "Task named Job disappeared without a closed-custody proof",
                )),
            };
        }
    }
    #[cfg(target_os = "linux")]
    {
        if super::unix::runtime::is_retained_runtime(identity) {
            // A detached Runtime owns its whole container namespace. The
            // namespace proof is the only acceptable closure evidence here;
            // do not fall through to a numeric process-group signal.
            return Err(Error::new(
                ErrorCode::ProcessCustodyUnproven,
                "detached Runtime termination requires the retained namespace owner",
            ));
        }
        if identity.host_boot_id != super::unix::host_boot_id()? {
            return Ok(TaskCustodyTermination::AlreadyClosed);
        }
        super::unix::terminate_recorded_task_group(identity.pid, identity.start_time)?;
    }
    #[cfg(not(any(windows, target_os = "linux")))]
    {
        let _ = &retained;
        return Err(Error::new(
            ErrorCode::PlatformUnsupported,
            "Task process-family termination is unsupported on this platform",
        ));
    }

    match restart_custody(&retained)? {
        RestartCustody::Closed { .. } => Ok(TaskCustodyTermination::TerminatedAndClosed),
        RestartCustody::Retained { .. } => Err(Error::new(
            ErrorCode::Unknown,
            "Task process family termination did not prove closed custody",
        )),
    }
}

#[cfg(windows)]
pub(crate) fn agent_custody_name(namespace: &str, agent: &str, generation: i64) -> String {
    // Global, not session-local: a daemon restarted in another logon session
    // must not mistake a still-live Job for a missing one.
    format!("Global\\eliot-{namespace}-{agent}-{generation}")
}

/// An Owner can resolve the missing family evidence only after all observable
/// custody has been checked. A failed observation also keeps the fence.
pub(crate) fn check_failed_exit_assertion(
    snapshot: &eliot_store::FailedGenerationExitSnapshot,
) -> Result<()> {
    let generation = &snapshot.retained;
    if generation.processes_truncated {
        return Err(Error::new(
            ErrorCode::ProcessCustodyUnproven,
            "retained process identities exceed the readback bound; use stop",
        ));
    }
    #[cfg(windows)]
    let live = matches!(
        restart_custody(generation)?,
        RestartCustody::Retained { .. }
    );
    #[cfg(target_os = "linux")]
    let live = linux_failed_exit_live(snapshot)?;
    #[cfg(not(any(windows, target_os = "linux")))]
    let live = if generation.processes.iter().any(|process| !process.exited) {
        return Err(Error::new(
            ErrorCode::ProcessCustodyUnproven,
            "this platform cannot check retained process identities",
        ));
    } else {
        false
    };
    if live {
        return Err(failed_custody_live(generation));
    }
    Ok(())
}

fn failed_custody_live(generation: &eliot_store::RetainedGeneration) -> Error {
    Error::new(
        ErrorCode::ProcessCustodyLive,
        format!(
            "an owned process or process family is still live; use swarm stop {} --generation {} for custody-proven termination",
            generation.agent, generation.generation
        ),
    )
}

#[cfg(windows)]
pub(crate) fn recheck_failed_job(generation: &eliot_store::RetainedGeneration) -> Result<()> {
    if matches!(
        restart_custody(generation)?,
        RestartCustody::Retained { .. }
    ) {
        return Err(failed_custody_live(generation));
    }
    Ok(())
}

#[cfg(windows)]
pub(super) fn windows_recorded_process_live(
    generation: &eliot_store::RetainedGeneration,
) -> Result<bool> {
    let identities: Vec<_> = generation
        .processes
        .iter()
        .map(|process| (process.identity.pid, process.identity.start_time))
        .collect();
    super::windows::process_snapshot_contains_any(&identities)
}

#[cfg(target_os = "linux")]
fn linux_failed_exit_live(snapshot: &eliot_store::FailedGenerationExitSnapshot) -> Result<bool> {
    for process in &snapshot.retained.processes {
        if process.identity.host_boot_id != snapshot.boot_id {
            continue;
        }
        let pid = process.identity.pid;
        if eliot_client::platform::linux_process::recorded_process_alive(
            pid,
            process.identity.start_time,
        )? || (process.role == "plugin" && !super::unix::recorded_process_group_empty(pid)?)
        {
            return Ok(true);
        }
    }
    for &leader in &snapshot.exited_plugin_groups {
        if !super::unix::recorded_process_group_empty(leader)? {
            return Ok(true);
        }
    }
    Ok(false)
}

/// Check the custody of a generation that an earlier daemon started.
pub fn restart_custody(generation: &eliot_store::RetainedGeneration) -> Result<RestartCustody> {
    if generation.processes_truncated {
        return Ok(RestartCustody::Retained {
            missing: "process_readback_truncated",
        });
    }
    #[cfg(windows)]
    {
        let Some(namespace) = generation.custody_namespace.as_deref() else {
            return Ok(RestartCustody::Retained {
                missing: "named_custody_unrecorded",
            });
        };
        let name = agent_custody_name(namespace, &generation.agent, generation.generation);
        if windows_recorded_process_live(generation)? {
            return Ok(RestartCustody::Retained {
                missing: "windows_process_live",
            });
        }
        if super::windows::named_job_exists(&name)? {
            return Ok(RestartCustody::Retained {
                missing: "windows_job_live",
            });
        }
        Ok(RestartCustody::Closed {
            evidence: "windows_job_closed",
            orphan_possible: false,
        })
    }
    #[cfg(target_os = "linux")]
    {
        let retained = generation
            .processes
            .iter()
            .find(|process| super::unix::runtime::is_retained_runtime(&process.identity));
        if let Some(retained) = retained {
            // Detached Runtime records describe the container's private
            // process namespace. A missing root or process group is not
            // evidence that descendants are gone; only a changed namespace
            // epoch proves closure.
            if generation
                .processes
                .iter()
                .filter(|process| process.role == "plugin")
                .count()
                != 1
                || generation
                    .processes
                    .iter()
                    .any(|process| process.identity.host_boot_id != retained.identity.host_boot_id)
            {
                return Ok(RestartCustody::Retained {
                    missing: "detached_runtime_namespace_binding_ambiguous",
                });
            }
            return match super::unix::runtime::namespace_ended(&retained.identity) {
                Ok(true) => Ok(RestartCustody::Closed {
                    evidence: "linux_container_namespace_ended",
                    orphan_possible: false,
                }),
                Ok(false) | Err(_) => Ok(RestartCustody::Retained {
                    missing: "linux_container_namespace_live_or_unknown",
                }),
            };
        }
        let boot = super::unix::host_boot_id()?;
        let mut leader = None;
        let mut current_boot = false;
        for process in &generation.processes {
            if process.identity.host_boot_id != boot {
                continue;
            }
            current_boot = true;
            if !process.exited
                && eliot_client::platform::linux_process::recorded_process_alive(
                    process.identity.pid,
                    process.identity.start_time,
                )?
            {
                return Ok(RestartCustody::Retained {
                    missing: "unix_process_live",
                });
            }
            if process.role == "plugin" {
                leader = Some(process.identity.pid);
            }
        }
        if generation.processes.is_empty() {
            return Ok(RestartCustody::Retained {
                missing: "unix_process_identity_unrecorded",
            });
        }
        if !current_boot {
            return Ok(RestartCustody::Closed {
                evidence: "host_rebooted",
                orphan_possible: false,
            });
        }
        let Some(leader) = leader else {
            return Ok(RestartCustody::Retained {
                missing: "unix_group_leader_unrecorded",
            });
        };
        Ok(if super::unix::recorded_process_group_empty(leader)? {
            RestartCustody::Closed {
                evidence: "unix_group_empty",
                orphan_possible: true,
            }
        } else {
            RestartCustody::Retained {
                missing: "unix_group_live",
            }
        })
    }
    #[cfg(not(any(windows, target_os = "linux")))]
    {
        let _ = generation;
        Ok(RestartCustody::Retained {
            missing: "custody_unsupported",
        })
    }
}

#[cfg(any(windows, unix))]
pub(super) fn spawn_io_error(action: &str, error: std::io::Error) -> AgentSpawnError {
    #[cfg(windows)]
    let invalid_image = {
        use windows_sys::Win32::Foundation::{
            ERROR_BAD_EXE_FORMAT, ERROR_BAD_FORMAT, ERROR_EXE_MACHINE_TYPE_MISMATCH,
        };
        matches!(
            error.raw_os_error().map(|code| code as u32),
            Some(ERROR_BAD_EXE_FORMAT | ERROR_BAD_FORMAT | ERROR_EXE_MACHINE_TYPE_MISMATCH)
        )
    };
    #[cfg(unix)]
    let invalid_image = error.raw_os_error() == Some(libc::ENOEXEC);

    let unrunnable = error.kind() == std::io::ErrorKind::NotFound || invalid_image;
    let error = io_error(action, error);
    if unrunnable {
        AgentSpawnError::ProgramUnrunnable(error)
    } else {
        AgentSpawnError::NotSpawned(error)
    }
}

fn io_error(action: &str, error: std::io::Error) -> Error {
    // Process-start failures are the OS/machine refusing: a missing binary
    // or denied execution is `environment`, never a secret, parameter or
    // prompt. The action names the gate, never a working directory.
    super::io_error(action, error)
        .with_where("platform.process.spawn")
        .with_origin(
            FailureOrigin::Environment,
            "OS refused the process start (missing binary, denied execution, or machine limit)",
        )
}
