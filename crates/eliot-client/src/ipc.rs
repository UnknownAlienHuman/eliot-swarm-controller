//! Connect without collecting the server-side LocalPeer.
use crate::io_error;
#[cfg(not(unix))]
use eliot_core::Error;
use eliot_core::ErrorCode;
use eliot_core::Result;
use tokio::time::Instant;

#[cfg(unix)]
type ClientStream = tokio::net::UnixStream;
#[cfg(windows)]
type ClientStream = tokio::net::windows::named_pipe::NamedPipeClient;
#[cfg(not(any(windows, unix)))]
type ClientStream = tokio::io::DuplexStream;

pub(crate) async fn connect(endpoint: &str, until: Instant) -> Result<ClientStream> {
    #[cfg(unix)]
    {
        let _ = until;
        let stream = tokio::net::UnixStream::connect(endpoint)
            .await
            .map_err(|error| io_error("connect Unix daemon socket", error))?;
        Ok(stream)
    }

    #[cfg(windows)]
    {
        use tokio::net::windows::named_pipe::ClientOptions;
        use windows_sys::Win32::Foundation::ERROR_PIPE_BUSY;

        loop {
            if Instant::now() >= until {
                // The pipe stayed busy: no request bytes were written, so
                // nothing was admitted and the call is safe to retry.
                return Err(Error::new(
                    ErrorCode::Unavailable,
                    "daemon IPC connect deadline elapsed before any request was sent",
                ));
            }
            match ClientOptions::new().open(endpoint) {
                Ok(client) => return Ok(client),
                Err(error) if error.raw_os_error() == Some(ERROR_PIPE_BUSY as i32) => {
                    // Wake on actual availability rather than leaving the
                    // writer idle during a fixed retry sleep. A wake does
                    // not reserve an instance, so retry only this connect.
                    crate::platform::windows::wait_pipe_available(endpoint, until).await?;
                }
                Err(error) => return Err(io_error("connect daemon named pipe", error)),
            }
        }
    }

    #[cfg(not(any(unix, windows)))]
    {
        let _ = (endpoint, until);
        Err(Error::new(
            ErrorCode::PlatformUnsupported,
            "local IPC is implemented for Windows and Unix",
        ))
    }
}
