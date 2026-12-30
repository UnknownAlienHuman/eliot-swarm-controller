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
use eliot_plugin::peer::{AttachmentDriver, RuntimeAttachment};
use eliot_plugin::{Peer, peer::journal::Binding};
use tokio::net::{UnixListener as TokioUnixListener, UnixStream as TokioUnixStream};
use tokio::sync::mpsc;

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

struct SupervisorIdentity {
    pid: u32,
    namespace: u64,
    marker: String,
}

fn supervisor_binding() -> Result<SupervisorIdentity> {
    let (pid, ticks) = supervisor_env()?;
    verify_supervisor(pid, ticks)
}

fn verify_supervisor(pid: u32, ticks: u64) -> Result<SupervisorIdentity> {
    let host_boot = super::host_boot_id()?;
    let namespace = namespace_inode(pid)?;
    let supervisor = eliot_client::platform::linux_process::read_linux_process_stat(pid)
        .map_err(|error| io_error("read Linux Runtime supervisor", error))?;
    let pid1 = eliot_client::platform::linux_process::read_linux_process_stat(1)
        .map_err(|error| io_error("read Linux PID namespace init identity", error))?;
    if supervisor.start_ticks != ticks
        || supervisor.state == eliot_core::ProcessState::Exited
        || namespace_inode(pid)? != namespace
        || namespace_inode(std::process::id())? != namespace
        || namespace_inode(1)? != namespace
    {
        return Err(identity_error(
            "Linux Runtime supervisor birth or PID namespace changed",
        ));
    }
    let container = container_identity()?;
    let namespace_epoch = eliot_core::task_revision_digest(
        format!("{host_boot}:{namespace}:{}", pid1.start_ticks).as_bytes(),
    );
    Ok(SupervisorIdentity {
        pid,
        namespace,
        marker: format!(
            "{IDENTITY_PREFIX}{}:{}:{pid}:{ticks}",
            &container[..32],
            &namespace_epoch[..32]
        ),
    })
}

fn namespace_inode(pid: u32) -> Result<u64> {
    std::fs::metadata(format!("/proc/{pid}/ns/pid"))
        .map(|metadata| metadata.ino())
        .map_err(|error| io_error("read Linux PID namespace identity", error))
}

fn container_identity() -> Result<String> {
    // Docker bind mounts its per-container hostname file. Its identity persists
    // across restart and distinguishes containers that share the same data path.
    let mut file = std::fs::File::open("/etc/hostname")
        .map_err(|error| io_error("open Docker container hostname", error))?;
    let stat = file
        .metadata()
        .map_err(|error| io_error("read Docker container hostname identity", error))?;
    let mut hostname = Vec::new();
    use std::io::Read;
    (&mut file)
        .take(256)
        .read_to_end(&mut hostname)
        .map_err(|error| io_error("read Docker container hostname", error))?;
    if hostname.is_empty() || hostname.len() == 256 || !stat.is_file() {
        return Err(identity_error(
            "Docker container hostname identity is unavailable",
        ));
    }
    Ok(eliot_core::task_revision_digest(
        &[
            &stat.dev().to_le_bytes()[..],
            &stat.ino().to_le_bytes()[..],
            &hostname,
        ]
        .concat(),
    ))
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

fn process_identity(pid: u32, supervisor: SupervisorIdentity) -> Result<ProcessIdentity> {
    let stat = eliot_client::platform::linux_process::read_linux_process_stat(pid)
        .map_err(|error| io_error("read detached Runtime identity", error))?;
    if stat.parent != supervisor.pid || namespace_inode(pid)? != supervisor.namespace {
        return Err(identity_error(
            "Detached Runtime is not a child of this supervisor epoch",
        ));
    }
    Ok(ProcessIdentity {
        host_boot_id: supervisor.marker,
        pid,
        start_time: stat.start_ticks,
    })
}

pub(crate) fn identity(pid: u32) -> Result<ProcessIdentity> {
    retained_identity(pid)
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
    let pidfd =
        process_fd(identity.pid).map_err(|error| io_error("open detached Runtime pidfd", error))?;
    if retained_identity(identity.pid)? != *identity {
        return Err(identity_error(
            "Detached Runtime identity changed while opening its pidfd",
        ));
    }
    Ok(pidfd)
}

pub(super) fn process_fd(pid: u32) -> io::Result<OwnedFd> {
    // SAFETY: pidfd_open accepts a positive PID and flags=0 and retains no pointers.
    let fd = unsafe { libc::syscall(libc::SYS_pidfd_open, pid as libc::pid_t, 0) };
    if fd < 0 {
        return Err(io::Error::last_os_error());
    }
    // SAFETY: successful pidfd_open returns a fresh owned descriptor.
    Ok(unsafe { OwnedFd::from_raw_fd(fd as i32) })
}

pub(crate) fn terminate_recorded_process(pid: u32, start_time: u64) -> Result<()> {
    let fd = match process_fd(pid) {
        Ok(fd) => fd,
        Err(error) if error.raw_os_error() == Some(libc::ESRCH) => return Ok(()),
        Err(error) => return Err(io_error("open Task process pidfd", error)),
    };
    if !eliot_client::platform::linux_process::recorded_process_alive(pid, start_time)? {
        return Ok(());
    }
    terminate_pinned(&fd)?;
    if !DetachedProcess::poll_exit(&fd, 5000)? {
        return Err(identity_error("The old Task process did not exit"));
    }
    Ok(())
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
        Self::poll_exit(&self.pidfd, 0)
    }

    fn poll_exit(pidfd: &OwnedFd, timeout_ms: i32) -> Result<bool> {
        let mut descriptor = libc::pollfd {
            fd: pidfd.as_raw_fd(),
            events: libc::POLLIN,
            revents: 0,
        };
        // SAFETY: descriptor points to one initialized pollfd.
        let result = unsafe { libc::poll(&mut descriptor, 1, timeout_ms) };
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
        terminate_pinned(&self.pidfd)
    }
}

pub(super) fn terminate_pinned(pidfd: &OwnedFd) -> Result<()> {
    // SAFETY: the pidfd is an owned stable reference to the validated
    // process, so SIGKILL cannot target a recycled numeric PID.
    let result = unsafe {
        libc::syscall(
            libc::SYS_pidfd_send_signal,
            pidfd.as_raw_fd(),
            libc::SIGKILL,
            std::ptr::null::<libc::siginfo_t>(),
            0u32,
        )
    };
    if result != 0 {
        return Err(io_error(
            "terminate process by pidfd",
            io::Error::last_os_error(),
        ));
    }
    Ok(())
}

pub(crate) fn is_retained_runtime(identity: &ProcessIdentity) -> bool {
    identity.host_boot_id.starts_with(IDENTITY_PREFIX)
}

/// Cold recovery requires the same Docker container and a new PID namespace
/// epoch. A different container can have live processes in a sibling namespace.
pub(crate) fn namespace_ended(identity: &ProcessIdentity) -> Result<bool> {
    if !is_retained_runtime(identity) {
        return Ok(false);
    }
    let (container, epoch) = container_epoch(&identity.host_boot_id)?;
    let current = retained_identity(std::process::id())?;
    let (current_container, current_epoch) = container_epoch(&current.host_boot_id)?;
    Ok(container == current_container && epoch != current_epoch)
}

fn container_epoch(marker: &str) -> Result<(&str, &str)> {
    let mut parts = marker[IDENTITY_PREFIX.len()..].split(':');
    let digest =
        |value: &str| value.len() == 32 && value.bytes().all(|byte| byte.is_ascii_hexdigit());
    match (
        parts.next(),
        parts.next(),
        parts.next(),
        parts.next(),
        parts.next(),
    ) {
        (Some(container), Some(epoch), Some(pid), Some(ticks), None)
            if digest(container)
                && digest(epoch)
                && pid.parse::<u32>().is_ok_and(|pid| pid > 0)
                && ticks.parse::<u64>().is_ok_and(|ticks| ticks > 0) =>
        {
            Ok((container, epoch))
        }
        _ => Err(identity_error(
            "Retained Linux Runtime boot identity is malformed",
        )),
    }
}

pub(in crate::platform) fn recorded_member_alive(identity: &ProcessIdentity) -> Result<bool> {
    if supervisor_binding()?.marker != identity.host_boot_id {
        return if namespace_ended(identity)? {
            Ok(false)
        } else {
            Err(identity_error(
                "Retained Linux Runtime process epoch could not be verified",
            ))
        };
    }
    eliot_client::platform::linux_process::recorded_process_alive(identity.pid, identity.start_time)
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
    let address = endpoint(bootstrap)?.into();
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

pub async fn run_detached_runtime<F, R>(run: R) -> Result<()>
where
    F: std::future::Future<Output = Result<()>>,
    R: FnOnce(
        Binding,
        mpsc::Receiver<(eliot_plugin::RpcRequest, eliot_plugin::peer::PeerClient)>,
        RuntimeAttachment,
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
        binding: bootstrap.binding.clone(),
        process,
    };
    let (requests, receive) = mpsc::channel(16);
    let (connection, attachment) = RuntimeAttachment::channel();
    let driver = serve_attachments(listener, &bootstrap, &hello, &requests, connection);
    let adapter = run(hello.binding.clone(), receive, attachment);
    tokio::select! {
        result = adapter => result,
        result = driver => result,
    }
}

async fn serve_attachments(
    listener: TokioUnixListener,
    bootstrap: &Bootstrap,
    hello: &Hello,
    requests: &mpsc::Sender<(eliot_plugin::RpcRequest, eliot_plugin::peer::PeerClient)>,
    mut connection: AttachmentDriver,
) -> Result<()> {
    let mut awaiting_first = true;
    loop {
        let peer = connection
            .accept(async {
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
                    let (reader, writer) = tokio::io::split(stream);
                    return Ok(Peer::from_io(reader, writer));
                }
            })
            .await?;
        awaiting_first = false;
        connection.forward(peer, requests.clone()).await;
    }
}
