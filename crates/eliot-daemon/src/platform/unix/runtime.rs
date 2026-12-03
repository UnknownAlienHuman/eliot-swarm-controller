#![allow(
    unsafe_code,
    reason = "Linux detached Runtime custody uses pidfds and abstract Unix sockets."
)]

use std::io;
use std::os::fd::{AsRawFd, FromRawFd, OwnedFd};
use std::os::linux::net::SocketAddrExt;
use std::os::unix::fs::MetadataExt;
use std::os::unix::net::{SocketAddr, UnixListener};
use std::time::Duration;

use eliot_core::{Error, ErrorCode, ProcessIdentity, Result};
use eliot_plugin::{Peer, peer::journal::Binding};
use tokio::net::{UnixListener as TokioUnixListener, UnixStream as TokioUnixStream};
use tokio::sync::{mpsc, watch};

use super::super::runtime_protocol::{Bootstrap, Hello, read_record};

const POLL_INTERVAL: Duration = Duration::from_millis(50);
const ATTACH_TIMEOUT: Duration = Duration::from_secs(10);
const IDENTITY_PREFIX: &str = "linux-container-runtime:";

fn io_error(action: &str, error: io::Error) -> Error {
    Error::new(ErrorCode::PlatformIo, format!("{action}: {error}"))
}

fn identity_error(message: impl Into<String>) -> Error {
    Error::new(ErrorCode::ProcessIdentity, message.into())
}

fn supervisor_binding() -> Result<(u32, u64, u64, u64, String)> {
    let value = std::env::var("ELIOT_CONTAINER_SUPERVISOR")
        .map_err(|_| identity_error("Linux detached Runtime lacks its supervisor epoch"))?;
    let (pid, ticks) = value
        .split_once(':')
        .and_then(|(pid, ticks)| Some((pid.parse::<u32>().ok()?, ticks.parse::<u64>().ok()?)))
        .filter(|(pid, ticks)| *pid > 0 && *ticks > 0)
        .ok_or_else(|| identity_error("Linux supervisor epoch is malformed"))?;
    verify_supervisor(pid, ticks)
}

fn verify_supervisor(pid: u32, ticks: u64) -> Result<(u32, u64, u64, u64, String)> {
    let host_boot = super::host_boot_id()?;
    let namespace = namespace_inode(pid)?;
    let supervisor = eliot_client::platform::linux_process::read_linux_process_stat(pid)
        .map_err(|error| io_error("read Linux Runtime supervisor", error))?;
    let pid1 = eliot_client::platform::linux_process::read_linux_process_stat(1)
        .map_err(|error| io_error("read Linux PID namespace init identity", error))?;
    if supervisor.start_ticks != ticks
        || namespace_inode(pid)? != namespace
        || namespace_inode(std::process::id())? != namespace
        || namespace_inode(1)? != namespace
    {
        return Err(identity_error(
            "Linux Runtime supervisor birth or PID namespace changed",
        ));
    }
    Ok((pid, ticks, namespace, pid1.start_ticks, host_boot))
}

fn namespace_inode(pid: u32) -> Result<u64> {
    std::fs::metadata(format!("/proc/{pid}/ns/pid"))
        .map(|metadata| metadata.ino())
        .map_err(|error| io_error("read Linux PID namespace identity", error))
}

fn runtime_host_marker(
    supervisor_pid: u32,
    supervisor_ticks: u64,
    namespace: u64,
    pid1_ticks: u64,
    boot: &str,
) -> String {
    format!("{IDENTITY_PREFIX}{boot}:{namespace}:{pid1_ticks}:{supervisor_pid}:{supervisor_ticks}")
}

fn retained_identity(pid: u32) -> Result<ProcessIdentity> {
    process_identity(pid, supervisor_binding()?)
}

pub(super) fn supervised_child_identity(
    pid: u32,
    supervisor_pid: u32,
    supervisor_ticks: u64,
) -> Result<ProcessIdentity> {
    process_identity(pid, verify_supervisor(supervisor_pid, supervisor_ticks)?)
}

fn process_identity(
    pid: u32,
    (supervisor_pid, supervisor_ticks, namespace, pid1_ticks, boot): (u32, u64, u64, u64, String),
) -> Result<ProcessIdentity> {
    let stat = eliot_client::platform::linux_process::read_linux_process_stat(pid)
        .map_err(|error| io_error("read detached Runtime identity", error))?;
    if stat.parent != supervisor_pid || namespace_inode(pid)? != namespace {
        return Err(identity_error(
            "Detached Runtime is not a child of this supervisor epoch",
        ));
    }
    // PID 1 owns this namespace and starts both the daemon and Runtime. Keep
    // its birth identity in the boot marker so a replacement supervisor in
    // the same namespace cannot claim custody of the old process.
    let marker = runtime_host_marker(
        supervisor_pid,
        supervisor_ticks,
        namespace,
        pid1_ticks,
        &boot,
    );
    Ok(ProcessIdentity {
        host_boot_id: marker,
        pid,
        start_time: stat.start_ticks,
    })
}

pub(crate) fn identity(pid: u32) -> Result<ProcessIdentity> {
    retained_identity(pid)
}

pub(crate) fn new_bootstrap(
    binding: Binding,
    job_name: String,
    data_scope: String,
    owner_token: &str,
) -> Result<Bootstrap> {
    let process = identity(std::process::id())?;
    Bootstrap::new(
        binding,
        job_name,
        data_scope,
        owner_token,
        process.host_boot_id,
    )
}

fn endpoint(bootstrap: &Bootstrap) -> Result<SocketAddr> {
    let name = format!("eliot-runtime-{}", bootstrap.endpoint_digest()?);
    SocketAddr::from_abstract_name(name.as_bytes())
        .map_err(|error| io_error("build Linux Runtime socket address", error))
}

fn bind_listener(address: &SocketAddr) -> Result<UnixListener> {
    let listener = UnixListener::bind_addr(address)
        .map_err(|error| io_error("bind Linux Runtime abstract socket", error))?;
    listener
        .set_nonblocking(true)
        .map_err(|error| io_error("configure Linux Runtime listener", error))?;
    Ok(listener)
}

fn peer_pid(fd: std::os::fd::RawFd) -> Result<u32> {
    let mut credentials = std::mem::MaybeUninit::<libc::ucred>::zeroed();
    let mut length = std::mem::size_of::<libc::ucred>() as libc::socklen_t;
    // SAFETY: the socket is live and both pointers refer to writable storage
    // of the sizes required by SO_PEERCRED.
    let result = unsafe {
        libc::getsockopt(
            fd,
            libc::SOL_SOCKET,
            libc::SO_PEERCRED,
            credentials.as_mut_ptr().cast(),
            &mut length,
        )
    };
    if result != 0 {
        return Err(io_error(
            "read Runtime socket peer credentials",
            io::Error::last_os_error(),
        ));
    }
    if length as usize != std::mem::size_of::<libc::ucred>() {
        return Err(identity_error(
            "Runtime socket peer credentials are malformed",
        ));
    }
    // SAFETY: getsockopt succeeded and returned the exact ucred structure size.
    let credentials = unsafe { credentials.assume_init() };
    u32::try_from(credentials.pid)
        .ok()
        .filter(|pid| *pid > 0)
        .ok_or_else(|| identity_error("Runtime socket peer PID is invalid"))
}

fn open_pidfd(identity: &ProcessIdentity) -> Result<OwnedFd> {
    if !is_retained_runtime(identity) || retained_identity(identity.pid)? != *identity {
        return Err(identity_error(
            "Detached Runtime identity did not match its process birth",
        ));
    }
    // SAFETY: pidfd_open accepts a positive PID and flags=0; it returns a new
    // descriptor or -1 without retaining pointers.
    let fd = unsafe { libc::syscall(libc::SYS_pidfd_open, identity.pid as libc::pid_t, 0) };
    if fd < 0 {
        return Err(io_error(
            "open detached Runtime pidfd",
            io::Error::last_os_error(),
        ));
    }
    // SAFETY: successful pidfd_open returns a fresh owned descriptor.
    let pidfd = unsafe { OwnedFd::from_raw_fd(fd as i32) };
    if retained_identity(identity.pid)? != *identity {
        return Err(identity_error(
            "Detached Runtime identity changed while opening its pidfd",
        ));
    }
    Ok(pidfd)
}

pub(crate) struct DetachedProcess {
    identity: ProcessIdentity,
    pidfd: OwnedFd,
}

impl DetachedProcess {
    pub(crate) fn open(identity: ProcessIdentity) -> Result<Self> {
        let pidfd = open_pidfd(&identity)?;
        Ok(Self { identity, pidfd })
    }

    pub(crate) fn identity(&self) -> &ProcessIdentity {
        &self.identity
    }

    /// True means the exact process referenced by this pidfd has exited.
    pub(crate) fn try_wait(&self) -> Result<bool> {
        let mut descriptor = libc::pollfd {
            fd: self.pidfd.as_raw_fd(),
            events: libc::POLLIN,
            revents: 0,
        };
        // SAFETY: descriptor points to one initialized pollfd and timeout zero
        // makes this a nonblocking observation.
        let result = unsafe { libc::poll(&mut descriptor, 1, 0) };
        if result < 0 {
            return Err(io_error(
                "poll detached Runtime pidfd",
                io::Error::last_os_error(),
            ));
        }
        if descriptor.revents & (libc::POLLERR | libc::POLLNVAL) != 0 {
            return Err(identity_error(
                "Detached Runtime pidfd returned an invalid exit observation",
            ));
        }
        Ok(result > 0 && descriptor.revents & (libc::POLLIN | libc::POLLHUP) != 0)
    }

    pub(crate) async fn wait(&mut self) -> Result<()> {
        loop {
            if self.try_wait()? {
                return Ok(());
            }
            #[expect(
                clippy::disallowed_methods,
                reason = "Poll one retained pidfd until Runtime exit is proven."
            )]
            tokio::time::sleep(POLL_INTERVAL).await;
        }
    }

    pub(crate) fn terminate(&self) -> Result<()> {
        // SAFETY: the pidfd is an owned stable reference to the validated
        // process, so SIGKILL cannot target a recycled numeric PID.
        let result = unsafe {
            libc::syscall(
                libc::SYS_pidfd_send_signal,
                self.pidfd.as_raw_fd(),
                libc::SIGKILL,
                std::ptr::null::<libc::siginfo_t>(),
                0u32,
            )
        };
        if result != 0 {
            return Err(io_error(
                "terminate detached Runtime by pidfd",
                io::Error::last_os_error(),
            ));
        }
        Ok(())
    }
}

pub(crate) fn is_retained_runtime(identity: &ProcessIdentity) -> bool {
    identity.host_boot_id.starts_with(IDENTITY_PREFIX)
}

/// A different host boot or PID namespace is positive evidence that the old
/// container Runtime cannot still be running. Same-namespace disagreement is
/// deliberately left unresolved, including a changed supervisor epoch.
pub(crate) fn namespace_ended(identity: &ProcessIdentity) -> Result<bool> {
    if !is_retained_runtime(identity) {
        return Ok(false);
    }
    let parts: Vec<_> = identity.host_boot_id[IDENTITY_PREFIX.len()..]
        .split(':')
        .collect();
    if parts.len() != 5 {
        return Err(identity_error(
            "Retained Linux Runtime boot identity is malformed",
        ));
    }
    let (pid, ticks) = supervisor_env()?;
    let current_namespace = namespace_inode(pid)?;
    let current_boot = super::host_boot_id()?;
    let supervisor = eliot_client::platform::linux_process::read_linux_process_stat(pid)
        .map_err(|error| io_error("verify current container supervisor", error))?;
    let current =
        eliot_client::platform::linux_process::read_linux_process_stat(std::process::id())
            .map_err(|error| io_error("verify current daemon parent", error))?;
    if supervisor.start_ticks != ticks
        || current.parent != pid
        || namespace_inode(std::process::id())? != current_namespace
        || namespace_inode(1)? != current_namespace
    {
        return Err(identity_error(
            "Current container supervisor could not be verified",
        ));
    }
    let retained_boot = parts[0];
    let retained_namespace = parts[1]
        .parse::<u64>()
        .map_err(|_| identity_error("Retained Linux PID namespace identity is malformed"))?;
    Ok(current_boot != retained_boot || current_namespace != retained_namespace)
}

fn supervisor_env() -> Result<(u32, u64)> {
    let value = std::env::var("ELIOT_CONTAINER_SUPERVISOR")
        .map_err(|_| identity_error("Container supervisor epoch is unavailable"))?;
    value
        .split_once(':')
        .and_then(|(pid, ticks)| Some((pid.parse::<u32>().ok()?, ticks.parse::<u64>().ok()?)))
        .filter(|(pid, ticks)| *pid > 0 && *ticks > 0)
        .ok_or_else(|| identity_error("Container supervisor epoch is malformed"))
}

pub(crate) async fn attach(
    bootstrap: &Bootstrap,
    identity: &ProcessIdentity,
    launched: bool,
) -> Result<TokioUnixStream> {
    let process = DetachedProcess::open(identity.clone())?;
    let address = endpoint(bootstrap)?;
    let started = tokio::time::Instant::now();
    let mut stream = loop {
        match TokioUnixStream::connect_addr(&address).await {
            Ok(stream) => break stream,
            Err(error)
                if launched
                    && started.elapsed() < ATTACH_TIMEOUT
                    && matches!(
                        error.kind(),
                        io::ErrorKind::ConnectionRefused | io::ErrorKind::NotFound
                    ) =>
            {
                if process.try_wait()? {
                    return Err(Error::new(
                        ErrorCode::ProcessGone,
                        "Runtime exited before attachment",
                    ));
                }
                #[expect(
                    clippy::disallowed_methods,
                    reason = "Bounded retry while the newly launched Runtime binds its abstract socket."
                )]
                tokio::time::sleep(POLL_INTERVAL).await;
            }
            Err(error) => return Err(io_error("connect retained Linux Runtime socket", error)),
        }
    };
    let peer = peer_pid(stream.as_raw_fd())?;
    if peer != identity.pid || retained_identity(peer)? != *identity || process.try_wait()? {
        return Err(identity_error(
            "Runtime socket peer did not match the retained process",
        ));
    }
    tokio::time::timeout(
        ATTACH_TIMEOUT,
        bootstrap.authenticate(&mut stream, identity),
    )
    .await
    .map_err(|_| Error::new(ErrorCode::Timeout, "Runtime authentication timed out"))??;
    if process.try_wait()? {
        return Err(Error::new(
            ErrorCode::ProcessGone,
            "Runtime exited during attachment",
        ));
    }
    Ok(stream)
}

pub async fn run_detached_codex_runtime<F, R>(run: R) -> Result<()>
where
    F: std::future::Future<Output = Result<()>>,
    R: FnOnce(
        Binding,
        mpsc::Receiver<(
            eliot_plugin::peer::RpcRequest,
            eliot_plugin::peer::PeerClient,
        )>,
        watch::Receiver<Option<eliot_plugin::peer::PeerClient>>,
    ) -> F,
{
    let bootstrap: Bootstrap = read_record(&mut tokio::io::stdin()).await?;
    bootstrap.binding.scope.validate()?;
    eliot_core::validate_command_id(&bootstrap.binding.start_op_id)?;
    let process = identity(std::process::id())?;
    if process.host_boot_id != bootstrap.boot_id {
        return Err(identity_error(
            "Runtime bootstrap supervisor epoch does not match",
        ));
    }
    let address = endpoint(&bootstrap)?;
    let listener = TokioUnixListener::from_std(bind_listener(&address)?)
        .map_err(|error| io_error("adopt Runtime listener", error))?;
    let hello = Hello {
        binding: bootstrap.binding,
        process,
    };
    let (requests, receive) = mpsc::channel(16);
    let (connection, watch) = watch::channel(None);
    let driver = serve_attachments(listener, &bootstrap, &hello, &requests, &connection);
    let adapter = run(hello.binding.clone(), receive, watch);
    tokio::select! {
        result = adapter => result,
        result = driver => result,
    }
}

async fn serve_attachments(
    listener: TokioUnixListener,
    bootstrap: &Bootstrap,
    hello: &Hello,
    requests: &mpsc::Sender<(
        eliot_plugin::peer::RpcRequest,
        eliot_plugin::peer::PeerClient,
    )>,
    connection: &watch::Sender<Option<eliot_plugin::peer::PeerClient>>,
) -> Result<()> {
    let mut awaiting_first = true;
    loop {
        let accepted = listener.accept();
        let (mut stream, _) = if awaiting_first {
            tokio::time::timeout(ATTACH_TIMEOUT, accepted)
                .await
                .map_err(|_| {
                    Error::new(
                        ErrorCode::Timeout,
                        "Runtime has no initial daemon attachment",
                    )
                })?
                .map_err(|error| io_error("accept Runtime attachment", error))?
        } else {
            accepted
                .await
                .map_err(|error| io_error("accept Runtime attachment", error))?
        };
        let Ok(peer_pid) = peer_pid(stream.as_raw_fd()) else {
            continue;
        };
        let Ok(peer_identity) = retained_identity(peer_pid) else {
            continue;
        };
        // The daemon is a sibling of the Runtime under the same supervisor;
        // its own PID/birth differs while its supervisor epoch must match.
        if peer_identity.host_boot_id != hello.process.host_boot_id {
            continue;
        }
        if !matches!(
            tokio::time::timeout(
                ATTACH_TIMEOUT,
                bootstrap.serve_handshake(&mut stream, hello)
            )
            .await,
            Ok(Ok(()))
        ) {
            continue;
        }
        awaiting_first = false;
        let (reader, writer) = tokio::io::split(stream);
        let peer = Peer::from_io(reader, writer);
        connection.send_replace(Some(peer.client()));
        peer.forward_requests(requests.clone()).await;
        connection.send_replace(None);
    }
}
