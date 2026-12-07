//! Protocol-independent native child transport for harness plugins.
//!
//! Process spawn and custody, the stdin writer queue, the bounded framed-line
//! pump, output drain and termination are identical for every stdio harness;
//! only line framing and request/response correlation differ. The JSON-RPC
//! layer ([`crate::native_stdio`]) and the stream-json layer (Claude) build
//! on this module so those pieces exist exactly once.

use eliot_core::ErrorCode;
use std::{
    collections::HashMap,
    ffi::OsString,
    path::PathBuf,
    process::{ExitStatus, Stdio},
    sync::{
        Arc, Mutex as StdMutex,
        atomic::{AtomicBool, AtomicU64, Ordering},
    },
    time::Duration,
};

use futures_util::{FutureExt, SinkExt, StreamExt};
use serde::{Deserialize, Serialize};
use serde_json::Value;
#[expect(
    clippy::disallowed_types,
    reason = "The native transport launches selected adapters inside owned process custody."
)]
use tokio::process::Command;
use tokio::{
    process::{ChildStdin, ChildStdout},
    sync::{mpsc, oneshot, watch},
    time::{Instant, timeout_at},
};
use tokio_util::{
    bytes::BytesMut,
    codec::{Decoder, FramedRead, FramedWrite, LinesCodec},
};

use eliot_core::{
    Error, Result, SecretPolicy, StderrSnapshot,
    limits::{MAX_FRAME_BYTES, MAX_NATIVE_INBOUND_FRAME_BYTES},
};

use crate::{StderrCapture, StderrView, harness_diagnostic, spawn_stderr, sync::LockExt};

/// Leading bytes inspected for an oversized record's envelope.
const OVERSIZED_PREFIX_CAP: usize = 2048;
/// Longest recorded JSON-RPC method name. Protocol tokens are short; longer
/// or non-token input is treated as not parseable, never stored.
const OVERSIZED_METHOD_CAP: usize = 64;
const NATIVE_EVENT_QUEUE: usize = 64;
pub const NATIVE_QUEUE_OVERFLOW_AT_EOF: &str = "native_transport.queue_overflow_at_eof";
const NATIVE_EXIT_DRAIN: Duration = Duration::from_secs(1);
const OVERSIZED_DISCARD_TIMEOUT: Duration = Duration::from_secs(10);

/// Kernel process birth identity. `start_time` is measured in the same OS
/// clock domain as [`process_birth_boundary`]. On Windows, `process_start_key`
/// preserves unique process identity independently of that ordering clock.
#[derive(Clone, Copy, Debug, Deserialize, Eq, PartialEq, Serialize)]
#[serde(deny_unknown_fields)]
pub struct ProcessBirthIdentity {
    pub pid: u32,
    pub start_time: u64,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub process_start_key: Option<u64>,
}

/// Read this process's immutable kernel birth identity.
pub fn current_process_birth_identity() -> Result<ProcessBirthIdentity> {
    process_birth_identity(std::process::id())
}

/// Read a live process's kernel birth identity for the given PID.
pub fn process_birth_identity(pid: u32) -> Result<ProcessBirthIdentity> {
    if pid == 0 {
        return Err(Error::new(
            ErrorCode::ProcessIdentity,
            "process id must be positive",
        ));
    }
    let (start_time, process_start_key) = process_birth::birth(pid)?;
    Ok(ProcessBirthIdentity {
        pid,
        start_time,
        process_start_key,
    })
}

/// Capture a prompt opening boundary in the same OS clock domain as process
/// birth identities, before dispatching the native prompt request.
pub fn process_birth_boundary() -> Result<u64> {
    process_birth::boundary()
}

#[cfg(windows)]
#[allow(
    unsafe_code,
    reason = "Platform process-birth evidence requires this isolated FFI adapter."
)]
mod process_birth {
    use eliot_core::ErrorCode;
    use std::{ffi::c_void, mem::size_of, ptr};

    use eliot_core::{Error, Result};
    use windows_sys::Win32::{
        Foundation::{
            CloseHandle, FARPROC, HANDLE, HMODULE, STATUS_BUFFER_OVERFLOW,
            STATUS_INFO_LENGTH_MISMATCH,
        },
        System::Threading::{OpenProcess, PROCESS_QUERY_LIMITED_INFORMATION},
    };

    const PROCESS_TELEMETRY_ID_INFORMATION_CLASS: i32 = 64;
    const MAX_PROCESS_TELEMETRY_BUFFER_BYTES: usize = 1024 * 1024;
    const MAX_PROCESS_TELEMETRY_QUERY_ATTEMPTS: usize = 3;

    // Microsoft documents this NT telemetry record, but ships no public SDK
    // header for it. Keep the local C-layout declaration aligned with that
    // documented field order; only the process key and birth-time prefix are
    // read. The two middle timestamps are unread padding preserving the C
    // offsets Windows fills.
    #[repr(C)]
    #[derive(Clone, Copy, Default)]
    struct ProcessTelemetryBirthPrefix {
        header_size: u32,
        process_id: u32,
        process_start_key: u64,
        _reserved: [u64; 2],
        create_unbiased_interrupt_time: u64,
    }

    type FarProc = unsafe extern "system" fn() -> isize;
    type NtQueryInformationProcess =
        unsafe extern "system" fn(HANDLE, i32, *mut c_void, u32, *mut u32) -> i32;
    type QueryUnbiasedInterruptTime = unsafe extern "system" fn(*mut u64) -> i32;

    #[link(name = "kernel32")]
    unsafe extern "system" {
        #[link_name = "LoadLibraryW"]
        fn load_library_w(name: *const u16) -> HMODULE;
        #[link_name = "FreeLibrary"]
        fn free_library(module: HMODULE) -> i32;
        #[link_name = "GetProcAddress"]
        fn get_proc_address(module: HMODULE, name: *const u8) -> FARPROC;
    }

    struct OwnedModule(HMODULE);

    impl Drop for OwnedModule {
        fn drop(&mut self) {
            // SAFETY: LoadLibraryW returned the reference owned by this value.
            unsafe { free_library(self.0) };
        }
    }

    struct OwnedProcess(HANDLE);

    impl Drop for OwnedProcess {
        fn drop(&mut self) {
            // SAFETY: this handle is uniquely owned by `OwnedProcess`.
            unsafe { CloseHandle(self.0) };
        }
    }

    fn unsupported(message: impl Into<String>) -> Error {
        Error::new(ErrorCode::Unsupported, message)
    }

    fn load_module(name: &str) -> Result<OwnedModule> {
        let mut wide_name: Vec<u16> = name.encode_utf16().collect();
        wide_name.push(0);
        // SAFETY: `wide_name` is NUL-terminated and remains alive for the call.
        let module = unsafe { load_library_w(wide_name.as_ptr()) };
        if module.is_null() {
            return Err(unsupported(format!("Windows module {name} is unavailable")));
        }
        Ok(OwnedModule(module))
    }

    fn resolve_proc(module: HMODULE, name: &'static [u8], label: &str) -> Result<FarProc> {
        // SAFETY: `name` is a NUL-terminated export name.
        unsafe { get_proc_address(module, name.as_ptr()) }
            .ok_or_else(|| unsupported(format!("Windows {label} export is unavailable")))
    }

    fn query_process_telemetry(handle: HANDLE, pid: u32) -> Result<(u64, u64)> {
        let ntdll = load_module("ntdll.dll")?;
        let raw = resolve_proc(
            ntdll.0,
            b"NtQueryInformationProcess\0",
            "NtQueryInformationProcess",
        )?;
        // SAFETY: winternl.h and windows-sys declare this exact system ABI; the
        // function is resolved dynamically as Microsoft requires for ntdll.
        let query: NtQueryInformationProcess = unsafe { std::mem::transmute(raw) };

        let record_size = size_of::<ProcessTelemetryBirthPrefix>();
        let mut output = vec![0u64; record_size.div_ceil(size_of::<u64>())];

        for attempt in 0..MAX_PROCESS_TELEMETRY_QUERY_ATTEMPTS {
            output.fill(0);
            // ProcessInformation is output-only; leave HeaderSize zeroed for
            // Windows to report the fixed header actually returned.
            let buffer_size = output.len() * size_of::<u64>();
            let mut returned = 0u32;
            // SAFETY: the buffer is writable/aligned, its length is passed, and
            // `returned` is a valid output pointer.
            let status = unsafe {
                query(
                    handle,
                    PROCESS_TELEMETRY_ID_INFORMATION_CLASS,
                    output.as_mut_ptr().cast(),
                    u32::try_from(buffer_size).expect("bounded telemetry buffer fits u32"),
                    &mut returned,
                )
            };

            if status >= 0 {
                let returned = usize::try_from(returned).unwrap_or(0);
                if returned < size_of::<ProcessTelemetryBirthPrefix>() || returned > buffer_size {
                    return Err(unsupported(
                        "Windows process telemetry returned an invalid length",
                    ));
                }

                // SAFETY: success and ReturnLength prove the prefix is initialized
                // in this aligned u64-backed buffer.
                let birth =
                    unsafe { ptr::read(output.as_ptr().cast::<ProcessTelemetryBirthPrefix>()) };
                let returned_header_size = usize::try_from(birth.header_size).unwrap_or(0);
                let minimum_header_size = size_of::<ProcessTelemetryBirthPrefix>();
                if returned_header_size < minimum_header_size || returned_header_size > returned {
                    return Err(unsupported(
                        "Windows process telemetry returned an invalid HeaderSize",
                    ));
                }
                if birth.process_id != pid {
                    return Err(unsupported(
                        "Windows process telemetry returned a different process identity",
                    ));
                }
                return Ok((
                    birth.create_unbiased_interrupt_time,
                    birth.process_start_key,
                ));
            }

            if status != STATUS_BUFFER_OVERFLOW && status != STATUS_INFO_LENGTH_MISMATCH {
                return Err(unsupported(format!(
                    "Windows process birth ordering is unavailable (NtQueryInformationProcess status 0x{:08X})",
                    status as u32
                )));
            }

            let required = usize::try_from(returned)
                .map_err(|_| unsupported("Windows telemetry record size is invalid"))?;
            if required <= buffer_size || required > MAX_PROCESS_TELEMETRY_BUFFER_BYTES {
                return Err(unsupported(
                    "Windows process birth ordering has an invalid required telemetry size",
                ));
            }
            if attempt + 1 == MAX_PROCESS_TELEMETRY_QUERY_ATTEMPTS {
                break;
            }
            output.resize(required.div_ceil(size_of::<u64>()), 0);
        }

        Err(unsupported(
            "Windows process birth telemetry did not fit after bounded ReturnLength retries",
        ))
    }

    pub fn birth(pid: u32) -> Result<(u64, Option<u64>)> {
        // SAFETY: no pointers are passed; only query rights are requested.
        let handle = unsafe { OpenProcess(PROCESS_QUERY_LIMITED_INFORMATION, 0, pid) };
        if handle.is_null() {
            return Err(Error::new(
                ErrorCode::ProcessIdentity,
                "could not open process to verify its birth identity",
            ));
        }
        let handle = OwnedProcess(handle);
        let (start_time, process_start_key) = query_process_telemetry(handle.0, pid)?;
        Ok((start_time, Some(process_start_key)))
    }

    pub fn boundary() -> Result<u64> {
        let kernel32 = load_module("kernel32.dll")?;
        let raw = resolve_proc(
            kernel32.0,
            b"QueryUnbiasedInterruptTime\0",
            "QueryUnbiasedInterruptTime",
        )?;
        // SAFETY: the function's documented ABI takes one writable u64 and
        // returns BOOL; the address came from kernel32's named export.
        let query: QueryUnbiasedInterruptTime = unsafe { std::mem::transmute(raw) };
        let mut time = 0u64;
        // SAFETY: `time` is a valid writable output value.
        if unsafe { query(&mut time) } == 0 {
            return Err(unsupported(
                "Windows unbiased interrupt-time boundary is unavailable",
            ));
        }
        Ok(time)
    }
}

#[cfg(target_os = "linux")]
#[allow(
    unsafe_code,
    reason = "Platform process-birth evidence requires this isolated FFI adapter."
)]
mod process_birth {
    use eliot_core::ErrorCode;
    use std::{fs, io};

    use eliot_core::{Error, Result};

    pub fn birth(pid: u32) -> Result<(u64, Option<u64>)> {
        let stat = fs::read_to_string(format!("/proc/{pid}/stat")).map_err(|_| {
            Error::new(
                ErrorCode::ProcessIdentity,
                "could not read process birth identity",
            )
        })?;
        let fields = stat
            .rfind(')')
            .and_then(|end| stat.get(end + 1..))
            .ok_or_else(|| Error::new(ErrorCode::ProcessIdentity, "process stat is malformed"))?;
        let start_time = fields
            .split_whitespace()
            .nth(19)
            .and_then(|value| value.parse().ok())
            .ok_or_else(|| {
                Error::new(
                    ErrorCode::ProcessIdentity,
                    "process start time is unavailable",
                )
            })?;
        Ok((start_time, None))
    }

    pub fn boundary() -> Result<u64> {
        let mut time = libc::timespec {
            tv_sec: 0,
            tv_nsec: 0,
        };
        // SAFETY: clock_gettime initializes the writable timespec. CLOCK_BOOTTIME
        // uses the same boot-relative clock as Linux /proc starttime.
        if unsafe { libc::clock_gettime(libc::CLOCK_BOOTTIME, &mut time) } != 0 {
            return Err(Error::new(
                ErrorCode::ProcessIdentity,
                io::Error::last_os_error().to_string(),
            ));
        }
        // SAFETY: sysconf takes no pointers and reports the kernel USER_HZ.
        let ticks_per_second = unsafe { libc::sysconf(libc::_SC_CLK_TCK) };
        if ticks_per_second <= 0 {
            return Err(Error::new(
                ErrorCode::ProcessIdentity,
                "kernel process clock rate is unavailable",
            ));
        }
        let seconds = u64::try_from(time.tv_sec)
            .map_err(|_| Error::new(ErrorCode::ProcessIdentity, "boot clock is invalid"))?;
        let nanos = u64::try_from(time.tv_nsec)
            .map_err(|_| Error::new(ErrorCode::ProcessIdentity, "boot clock is invalid"))?;
        Ok(seconds
            .saturating_mul(ticks_per_second as u64)
            .saturating_add(nanos.saturating_mul(ticks_per_second as u64) / 1_000_000_000))
    }
}

#[cfg(not(any(windows, target_os = "linux")))]
mod process_birth {
    use eliot_core::ErrorCode;
    use eliot_core::{Error, Result};

    pub fn birth(_pid: u32) -> Result<(u64, Option<u64>)> {
        Err(Error::new(
            ErrorCode::Unsupported,
            "kernel process birth identity is unavailable on this platform",
        ))
    }

    pub fn boundary() -> Result<u64> {
        Err(Error::new(
            ErrorCode::Unsupported,
            "kernel process birth boundary is unavailable on this platform",
        ))
    }
}

/// Display nouns for transport diagnostics, e.g. `("Muse", "Muse session
/// host")`. The protocol layers pass their exact historical labels so
/// shared errors read exactly as before.
#[derive(Clone, Copy)]
pub struct NativeLabels {
    pub short: &'static str,
    pub server: &'static str,
}

#[derive(Clone)]
pub struct NativeLaunch {
    pub program: OsString,
    pub args: Vec<OsString>,
    pub cwd: PathBuf,
    pub environment: Vec<(OsString, OsString)>,
}

// Only the detached Runtime entrypoint provides a platform Job owner. The
// adapter uses the same native transport and launches through that owner.
#[cfg(windows)]
tokio::task_local! {
    static RUNTIME_SPAWNER: Box<NativeSpawner>;
}

#[cfg(windows)]
#[expect(
    clippy::disallowed_types,
    reason = "The Runtime spawner accepts the native transport's configured Windows command."
)]
type NativeSpawner = dyn Fn(&mut Command) -> Result<tokio::process::Child> + Send;

#[cfg(windows)]
pub async fn with_runtime_spawner<T>(
    spawner: Box<NativeSpawner>,
    run: impl std::future::Future<Output = T>,
) -> T {
    RUNTIME_SPAWNER.scope(spawner, run).await
}

/// Give a Windows console child an invisible console that its tools can inherit.
#[cfg(windows)]
#[expect(
    clippy::disallowed_types,
    reason = "This helper configures console creation for the caller's owned process."
)]
pub fn hide_console(command: &mut Command) {
    command.creation_flags(windows_sys::Win32::System::Threading::CREATE_NO_WINDOW);
}

/// Start a configured vendor process in the current Runtime's Job when attached.
#[cfg(windows)]
#[expect(
    clippy::disallowed_types,
    reason = "Receive the native transport's configured command for the current Runtime."
)]
pub fn spawn_runtime_child(command: &mut Command) -> Option<Result<tokio::process::Child>> {
    RUNTIME_SPAWNER.try_with(|spawner| spawner(command)).ok()
}

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum StreamState {
    Open,
    Overflow,
    Closed,
    Malformed(NativeStreamFault),
}

/// Bounded, nonsecret cause of a StreamState::Malformed transition.
/// Fixed classes only: no frame bytes, bodies, or credentials cross here.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum NativeStreamFault {
    /// The bounded line reader rejected a line over its configured limit.
    /// Carries the measured length, the limit, and whatever the bounded
    /// prefix proved about the JSON-RPC envelope.
    FrameOversized(OversizedFrame),
    /// The line reader returned `InvalidData`, including its UTF-8 decoder path.
    FrameInvalidData,
    /// The line reader returned an I/O error other than `InvalidData`.
    FrameIo,
    /// A framed line was not valid JSON.
    Json,
    /// A parsed record did not match its protocol envelope.
    Envelope,
    /// Stdout stayed open past the post-exit drain deadline.
    Drain,
    /// A malformed record without a finer proven kind.
    Unclassified,
}

impl NativeStreamFault {
    pub fn label(self) -> &'static str {
        match self {
            Self::FrameOversized(_) => "frame_oversized",
            Self::FrameInvalidData => "frame_invalid_data",
            Self::FrameIo => "frame_io",
            Self::Json => "invalid_json",
            Self::Envelope => "invalid_envelope",
            Self::Drain => "exit_drain",
            Self::Unclassified => "unclassified",
        }
    }

    /// Bounded, secret-free gap detail. Identical to [`label`](Self::label)
    /// except an oversized frame appends its measured length, the limit, and
    /// whatever the bounded prefix proved (envelope kind, token-filtered
    /// method). Never carries frame bytes, bodies, or credentials.
    pub fn describe(self) -> String {
        match self {
            Self::FrameOversized(detail) => detail.describe(),
            _ => self.label().to_owned(),
        }
    }
}

/// What the bounded oversized-line prefix proved about the frame's JSON-RPC
/// envelope. Presence-only: id values are never recorded.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum OversizedFrameKind {
    /// No top-level `method` or `id` key parsed from the prefix.
    Unknown,
    /// Top-level `method` without `id`: a server-to-client notification.
    Notification,
    /// Top-level `method` and `id`: a server-to-client request.
    Request,
    /// Top-level `id` without `method`: a response to one of our own calls.
    Response,
}

impl OversizedFrameKind {
    pub fn as_str(self) -> &'static str {
        match self {
            Self::Unknown => "unknown",
            Self::Notification => "notification",
            Self::Request => "request",
            Self::Response => "response",
        }
    }
}

/// Bounded, secret-free description of one over-limit native frame.
/// Fixed shape only: byte counts, the envelope kind the bounded prefix
/// proved, and an allowlisted method name when one parsed. The method is
/// recorded only when it exactly matches the caller's per-adapter known
/// protocol set (plus a token-charset guard), so arbitrary host tokens,
/// identifiers and free-text bodies can never be recorded here even when
/// the frame is malformed. `lower_bound` marks lengths observed while the
/// line was still open (fault published at the threshold): the true line
/// is at least this long.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub struct OversizedFrame {
    limit_bytes: u32,
    length_bytes: u64,
    kind: OversizedFrameKind,
    jsonrpc_v2: bool,
    lower_bound: bool,
    method_len: u8,
    method_bytes: [u8; OVERSIZED_METHOD_CAP],
}

impl OversizedFrame {
    /// Diagnose from a bounded line prefix with an exact length (the line
    /// ended at a newline or EOF, so its total is known).
    pub fn parse(
        limit_bytes: usize,
        length_bytes: u64,
        prefix: &[u8],
        known_methods: &[&str],
    ) -> Self {
        let mut envelope = OversizedEnvelopeScanner::default();
        envelope.feed(prefix);
        envelope.frame(limit_bytes, length_bytes, known_methods, false)
    }

    /// Fallback when the line itself is in hand but no prefix was captured.
    /// Defensive only: the bounded reader always captures a prefix.
    pub fn unparsed(limit_bytes: usize, length_bytes: u64) -> Self {
        Self::new(
            limit_bytes,
            length_bytes,
            OversizedFrameKind::Unknown,
            false,
            None,
            &[],
            false,
        )
    }

    fn new(
        limit_bytes: usize,
        length_bytes: u64,
        kind: OversizedFrameKind,
        jsonrpc_v2: bool,
        method: Option<&str>,
        known_methods: &[&str],
        lower_bound: bool,
    ) -> Self {
        let mut method_bytes = [0u8; OVERSIZED_METHOD_CAP];
        let mut method_len = 0u8;
        if let Some(name) = method
            && !name.is_empty()
            && name.len() <= OVERSIZED_METHOD_CAP
            && name.bytes().all(is_oversized_method_char)
            && known_methods.contains(&name)
        {
            method_bytes[..name.len()].copy_from_slice(name.as_bytes());
            method_len = name.len() as u8;
        }
        Self {
            limit_bytes: u32::try_from(limit_bytes).unwrap_or(u32::MAX),
            length_bytes,
            kind,
            jsonrpc_v2,
            lower_bound,
            method_len,
            method_bytes,
        }
    }

    pub fn limit_bytes(self) -> u32 {
        self.limit_bytes
    }

    pub fn length_bytes(self) -> u64 {
        self.length_bytes
    }

    pub fn kind(self) -> OversizedFrameKind {
        self.kind
    }

    /// Whether the bounded prefix proved the JSON-RPC 2.0 version field.
    fn is_jsonrpc_v2(self) -> bool {
        self.jsonrpc_v2
    }

    /// The parsed JSON-RPC method, if one parsed and matched the adapter's
    /// known protocol set. `None` means absent, unknown, or not allowlisted,
    /// never a redaction.
    pub fn method(&self) -> Option<&str> {
        if self.method_len == 0 {
            return None;
        }
        // Token-filtered ASCII by construction, so this cannot fail.
        std::str::from_utf8(&self.method_bytes[..usize::from(self.method_len)]).ok()
    }

    /// Bounded one-line diagnosis, e.g.
    /// `frame_oversized len=1834521 limit=8388608 kind=response` or
    /// `frame_oversized len=2100000 limit=8388608 kind=notification method=item/completed`.
    /// Lower-bound lengths (fault published at the threshold, before the
    /// newline) render as `len>=n`.
    pub fn describe(self) -> String {
        let mut text = format!(
            "frame_oversized len{}={} limit={} kind={}",
            if self.lower_bound { ">" } else { "" },
            self.length_bytes,
            self.limit_bytes,
            self.kind.as_str(),
        );
        if self.method_len != 0
            && let Ok(method) =
                std::str::from_utf8(&self.method_bytes[..usize::from(self.method_len)])
        {
            text.push_str(" method=");
            text.push_str(method);
        }
        text
    }
}

fn is_oversized_method_char(byte: u8) -> bool {
    matches!(
        byte,
        b'A'..=b'Z' | b'a'..=b'z' | b'0'..=b'9' | b'/' | b'.' | b'_' | b'-'
    )
}

#[derive(Clone, Copy)]
enum OversizedField {
    JsonRpc,
    Method,
}

/// Incremental top-level JSON-RPC header scanner. It stores at most one
/// short key or method token while discarded bodies stream past.
#[derive(Default)]
struct OversizedEnvelopeScanner {
    object_depth: u32,
    array_depth: u32,
    root_seen: bool,
    root_object: bool,
    root_closed: bool,
    in_string: bool,
    escaped: bool,
    string_top_level: bool,
    string_field: Option<OversizedField>,
    string_valid: bool,
    string_overflow: bool,
    string_bytes: Vec<u8>,
    closed_string: Option<(Vec<u8>, bool)>,
    pending_value: Option<OversizedField>,
    has_id: bool,
    jsonrpc_seen: bool,
    jsonrpc_v2: bool,
    method_seen: bool,
    method_conflicted: bool,
    method: Option<String>,
    ambiguous: bool,
}

impl OversizedEnvelopeScanner {
    fn feed(&mut self, bytes: &[u8]) {
        for byte in bytes {
            self.feed_byte(*byte);
        }
    }

    fn feed_byte(&mut self, byte: u8) {
        if self.in_string {
            if self.escaped {
                self.escaped = false;
                self.string_valid = false;
            } else if byte == b'\\' {
                self.escaped = true;
                self.string_valid = false;
            } else if byte == b'"' {
                self.finish_string();
            } else if byte < 0x20 {
                self.string_valid = false;
            } else {
                self.push_string_byte(byte);
            }
            return;
        }

        if self.root_closed {
            self.ambiguous |= !matches!(byte, b' ' | b'\t' | b'\r');
            return;
        }

        if let Some(field) = self.pending_value {
            if byte.is_ascii_whitespace() {
                return;
            }
            self.pending_value = None;
            if byte == b'"' {
                self.begin_string(false, Some(field));
                return;
            }
            self.invalidate_value(field);
        }

        if self.closed_string.is_some() {
            if byte.is_ascii_whitespace() {
                return;
            }
            if byte == b':' {
                let (key, valid) = self.closed_string.take().unwrap_or_default();
                if !valid {
                    self.ambiguous = true;
                    return;
                }
                match key.as_slice() {
                    b"id" => self.has_id = true,
                    b"jsonrpc" => {
                        if self.jsonrpc_seen {
                            self.jsonrpc_v2 = false;
                        } else {
                            self.jsonrpc_seen = true;
                            self.pending_value = Some(OversizedField::JsonRpc);
                        }
                    }
                    b"method" => {
                        if self.method_seen {
                            self.method_conflicted = true;
                            self.method = None;
                        } else {
                            self.method_seen = true;
                            self.pending_value = Some(OversizedField::Method);
                        }
                    }
                    _ => {}
                }
                return;
            }
            self.closed_string = None;
        }

        if !self.root_seen {
            if byte.is_ascii_whitespace() {
                return;
            }
            self.root_seen = true;
            self.root_object = byte == b'{';
        }

        match byte {
            b'"' => {
                let top_level = self.root_object && self.object_depth == 1 && self.array_depth == 0;
                self.begin_string(top_level, None);
            }
            b'{' => self.object_depth = self.object_depth.saturating_add(1),
            b'}' => {
                if self.object_depth == 0 {
                    self.ambiguous = true;
                } else {
                    self.object_depth -= 1;
                    self.root_closed = self.object_depth == 0 && self.array_depth == 0;
                }
            }
            b'[' => self.array_depth = self.array_depth.saturating_add(1),
            b']' => {
                if self.array_depth == 0 {
                    self.ambiguous = true;
                } else {
                    self.array_depth -= 1;
                }
            }
            _ => {}
        }
    }

    fn begin_string(&mut self, top_level: bool, field: Option<OversizedField>) {
        self.in_string = true;
        self.escaped = false;
        self.string_top_level = top_level;
        self.string_field = field;
        self.string_valid = true;
        self.string_overflow = false;
        self.string_bytes.clear();
    }

    fn push_string_byte(&mut self, byte: u8) {
        if self.string_field.is_some() || self.string_top_level {
            if self.string_bytes.len() < OVERSIZED_METHOD_CAP {
                self.string_bytes.push(byte);
            } else {
                self.string_overflow = true;
            }
        }
    }

    fn finish_string(&mut self) {
        self.in_string = false;
        let valid = self.string_valid && !self.string_overflow;
        if let Some(field) = self.string_field.take() {
            let bytes = std::mem::take(&mut self.string_bytes);
            self.accept_value(field, valid, &bytes);
        } else if self.string_top_level {
            self.closed_string = Some((std::mem::take(&mut self.string_bytes), valid));
        } else {
            self.string_bytes.clear();
        }
    }

    fn accept_value(&mut self, field: OversizedField, valid: bool, bytes: &[u8]) {
        match field {
            OversizedField::JsonRpc => {
                self.jsonrpc_v2 = valid && bytes == b"2.0";
            }
            OversizedField::Method => {
                let method = valid
                    && !bytes.is_empty()
                    && bytes.len() <= OVERSIZED_METHOD_CAP
                    && bytes.iter().copied().all(is_oversized_method_char);
                self.method = method
                    .then(|| std::str::from_utf8(bytes).ok().map(ToOwned::to_owned))
                    .flatten();
            }
        }
    }

    fn invalidate_value(&mut self, field: OversizedField) {
        match field {
            OversizedField::JsonRpc => self.jsonrpc_v2 = false,
            OversizedField::Method => self.method = None,
        }
    }

    fn kind(&self) -> OversizedFrameKind {
        match (
            self.method.is_some() && !self.method_conflicted,
            self.has_id,
        ) {
            (true, true) => OversizedFrameKind::Request,
            (true, false) => OversizedFrameKind::Notification,
            (false, true) => OversizedFrameKind::Response,
            (false, false) => OversizedFrameKind::Unknown,
        }
    }

    fn frame(
        &self,
        limit_bytes: usize,
        length_bytes: u64,
        known_methods: &[&str],
        lower_bound: bool,
    ) -> OversizedFrame {
        let header_valid = !self.ambiguous && !self.method_conflicted;
        let method = header_valid.then_some(self.method.as_deref()).flatten();
        OversizedFrame::new(
            limit_bytes,
            length_bytes,
            if header_valid {
                self.kind()
            } else {
                OversizedFrameKind::Unknown
            },
            header_valid && self.jsonrpc_v2,
            method,
            known_methods,
            lower_bound,
        )
    }
}

/// One owned native child: process waiter, stdin writer queue, stdout-reader
/// task ownership, stderr capture. The protocol layer spawns its own reader
/// task over the returned stdout (framing is its business) and hands the
/// task back for drain ownership.
pub struct NativeChild {
    pid: Option<u32>,
    kill: Option<oneshot::Sender<()>>,
    process_exit: watch::Receiver<Option<ProcessExit>>,
    process_task: Option<tokio::task::JoinHandle<()>>,
    writer: NativeWriter,
    output_reader: Option<tokio::task::JoinHandle<Result<()>>>,
    output_reader_result: Option<Result<()>>,
    /// Present until [`NativeChild::await_output_drained`] finishes stderr.
    pub stderr: Option<StderrCapture>,
    stderr_view: StderrView,
    policy: SecretPolicy,
    labels: NativeLabels,
}

#[derive(Clone)]
pub(crate) struct ProcessExit {
    status: ExitStatus,
    observed_at: Instant,
}

/// One stdin writer queue. Cloned into the protocol client; every write and
/// close serializes on the queue with the caller's absolute deadline. The
/// queue empties on input shutdown or child exit.
#[derive(Clone)]
pub struct NativeWriter {
    writer: Arc<tokio::sync::Mutex<Option<FramedWrite<ChildStdin, LinesCodec>>>>,
    process_exited: Arc<AtomicBool>,
    reader_closed: Arc<AtomicBool>,
    unavailable: watch::Sender<bool>,
    labels: NativeLabels,
}

/// Correlated request/response calls: id minting plus the pending map. The
/// protocol layer decides the wire envelope and the response mapping.
#[derive(Clone)]
pub struct PendingCalls {
    calls: Arc<StdMutex<HashMap<String, PendingEntry>>>,
    next_id: Arc<AtomicU64>,
    closed: Arc<AtomicBool>,
    id_prefix: &'static str,
    labels: NativeLabels,
}

struct PendingEntry {
    sender: oneshot::Sender<Result<Value>>,
    method: String,
    request_bytes: usize,
    started: std::time::Instant,
}

pub struct PendingGuard {
    pending: PendingCalls,
    id: String,
}

/// What one decoded stream record means to the pump.
pub enum PumpAction<Frame> {
    /// A protocol frame for the event task (subject to the queue bound).
    Emit(Frame),
    /// A server request. The peer waits for exactly one reply, so the
    /// overflow latch never drops it.
    Request(Frame),
    /// A disposable frame. The builder receives whether an earlier
    /// disposable frame was dropped before this one.
    BestEffort(Box<dyn FnOnce(bool) -> Frame + Send>),
    /// A correlated reply for one pending call.
    Route { key: String, result: Result<Value> },
    /// The stream is unusable from here on; the pump gaps and fails pending.
    Malformed(String),
    /// A record the protocol ignores (e.g. an echo of our own input).
    Skip,
}

/// The event task's single ordered view over ordinary frames and server
/// requests. Server requests use their own unbounded queue: native peers bound
/// the number of outstanding requests by waiting for each response. Sequence
/// numbers preserve their wire order relative to bounded notifications.
pub struct NativeFrameReceiver<Frame> {
    // Native startup futures transfer this receiver through several frames.
    queues: Box<NativeFrameQueues<Frame>>,
}

struct NativeFrameQueues<Frame> {
    frames: mpsc::Receiver<(u64, Frame)>,
    requests: mpsc::UnboundedReceiver<(u64, Frame)>,
    frame_pending: Option<(u64, Frame)>,
    request_pending: Option<(u64, Frame)>,
}

impl<Frame> NativeFrameReceiver<Frame> {
    pub fn try_recv(&mut self) -> Option<Frame> {
        let queues = &mut *self.queues;
        if queues.frame_pending.is_none() {
            queues.frame_pending = queues.frames.try_recv().ok();
        }
        if queues.request_pending.is_none() {
            queues.request_pending = queues.requests.try_recv().ok();
        }
        // A request can arrive after the first frame probe. Its earlier
        // notifications have already been queued by the same pump.
        if queues.frame_pending.is_none() && queues.request_pending.is_some() {
            queues.frame_pending = queues.frames.try_recv().ok();
        }
        let take_request = match (
            queues.frame_pending.as_ref(),
            queues.request_pending.as_ref(),
        ) {
            (Some((frame_seq, _)), Some((request_seq, _))) => request_seq < frame_seq,
            (None, Some(_)) => true,
            _ => false,
        };
        if take_request {
            queues.request_pending.take().map(|(_, frame)| frame)
        } else {
            queues.frame_pending.take().map(|(_, frame)| frame)
        }
    }

    pub async fn recv(&mut self) -> Option<Frame> {
        loop {
            if let Some(frame) = self.try_recv() {
                return Some(frame);
            }
            let queues = &mut *self.queues;
            let frame_open = !queues.frames.is_closed() || !queues.frames.is_empty();
            let requests_open = !queues.requests.is_closed() || !queues.requests.is_empty();
            if !frame_open && !requests_open {
                return None;
            }
            tokio::select! {
                item = queues.frames.recv(), if frame_open => {
                    queues.frame_pending = item;
                }
                item = queues.requests.recv(), if requests_open => {
                    queues.request_pending = item;
                }
            }
        }
    }

    pub fn is_empty(&self) -> bool {
        self.queues.frame_pending.is_none()
            && self.queues.request_pending.is_none()
            && self.queues.frames.is_empty()
            && self.queues.requests.is_empty()
    }

    pub fn is_closed(&self) -> bool {
        self.queues.frames.is_closed() && self.queues.requests.is_closed()
    }

    pub fn notification_capacity(&self) -> usize {
        self.queues.frames.max_capacity()
    }
}

/// How the pump delivers emitted frames when the bounded queue is full.
/// A lossless consumer keeps draining independently of correlated replies.
/// A consumer that may wait for a reply while holding up delivery must select
/// [`PumpMode::LossyOverflow`].
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum PumpMode {
    /// `try_send`; on a full queue latch overflow and drop later emits.
    LossyOverflow,
    /// Wait for queue space holding at most one frame, respecting receiver
    /// closure and the existing exit-drain deadline.
    LosslessBackpressure,
}

/// Read one retained process exit. The waiter publishes `Some(status)`
/// then drops its sender; Tokio reports closure even when that final
/// value is retained, so a closed channel is reread and only a still-
/// `None` value concludes unknown.
fn read_process_exit(
    process_exit: &watch::Receiver<Option<ProcessExit>>,
    short: &'static str,
) -> Result<Option<ExitStatus>> {
    let status = process_exit.borrow().as_ref().map(|exit| exit.status);
    if status.is_some() {
        return Ok(status);
    }
    if process_exit.has_changed().is_err() {
        let status = process_exit.borrow().as_ref().map(|exit| exit.status);
        if status.is_some() {
            return Ok(status);
        }
        return Err(Error::new(
            ErrorCode::Unknown,
            format!("{short} process exit could not be confirmed"),
        ));
    }
    Ok(None)
}

impl NativeChild {
    pub async fn spawn(
        launch: NativeLaunch,
        policy: SecretPolicy,
        labels: NativeLabels,
    ) -> Result<(Self, ChildStdout)> {
        #[expect(
            clippy::disallowed_methods,
            reason = "This statement constructs a process owned by this module."
        )]
        #[expect(
            clippy::disallowed_types,
            reason = "This launch builds the native adapter's owned child command."
        )]
        let mut command = Command::new(&launch.program);
        command
            .args(&launch.args)
            .current_dir(&launch.cwd)
            .envs(launch.environment)
            .stdin(Stdio::piped())
            .stdout(Stdio::piped())
            .stderr(Stdio::piped())
            .kill_on_drop(true);

        #[cfg(windows)]
        hide_console(&mut command);

        #[expect(
            clippy::disallowed_types,
            reason = "The default spawner owns this adapter's configured native command."
        )]
        let spawn = |command: &mut Command| {
            command.spawn().map_err(|error| {
                Error::new(
                    // Only Command::spawn failure proves no child was created.
                    // Later pipe/custody failures retain the conservative code.
                    ErrorCode::NativeSpawnRefused,
                    policy.redact_text(&format!(
                        "could not start the configured {}: {error}",
                        labels.server
                    )),
                )
                .with_where(format!(
                    "plugin.{}.start.spawn",
                    labels.short.to_ascii_lowercase()
                ))
                .with_origin(
                    eliot_core::FailureOrigin::Environment,
                    "OS refused native process creation",
                )
            })
        };
        #[cfg(windows)]
        let mut child = if let Some(result) = spawn_runtime_child(&mut command) {
            result?
        } else {
            spawn(&mut command)?
        };
        #[cfg(not(windows))]
        let mut child = spawn(&mut command)?;
        let stdin = child.stdin.take().ok_or_else(|| {
            Error::new(
                ErrorCode::NativeSpawn,
                format!("{} stdin was not piped", labels.server),
            )
        })?;
        let stdout = child.stdout.take().ok_or_else(|| {
            Error::new(
                ErrorCode::NativeSpawn,
                format!("{} stdout was not piped", labels.server),
            )
        })?;
        let stderr = child.stderr.take().ok_or_else(|| {
            Error::new(
                ErrorCode::NativeSpawn,
                format!("{} stderr was not piped", labels.server),
            )
        })?;
        let stderr = spawn_stderr(stderr, Arc::new(policy.clone()));
        let pid = child.id();
        {
            // Metadata only: exe basename, argv count, pid. Never argv
            // values, cwd, or environment.
            let exe = std::path::Path::new(&launch.program)
                .file_name()
                .map(|name| name.to_string_lossy().into_owned())
                .unwrap_or_else(|| launch.program.to_string_lossy().into_owned());
            let exe: String = exe.chars().take(128).collect();
            crate::debug::record(
                "plugin.process.start",
                &[("server", labels.server), ("exe", exe.as_str())],
                &[
                    ("argv", launch.args.len().min(u64::MAX as usize) as u64),
                    ("pid", u64::from(pid.unwrap_or(0))),
                    ("has_pid", u64::from(pid.is_some())),
                ],
            );
        }
        let (exit_tx, process_exit) = watch::channel(None);
        let (kill, mut kill_rx) = oneshot::channel();
        let server = labels.server;
        let writer = NativeWriter::new(stdin, labels);
        let exit_writer = writer.clone();
        let process_task = tokio::spawn(async move {
            let result = tokio::select! {
                status = child.wait() => status,
                _ = &mut kill_rx => {
                    match child.start_kill() {
                        Ok(()) => child.wait().await,
                        Err(kill_error) => match child.try_wait() {
                            Ok(Some(status)) => Ok(status),
                            Ok(None) => Err(kill_error),
                            Err(wait_error) => Err(wait_error),
                        },
                    }
                }
            };
            exit_writer.mark_process_exited();
            {
                // Metadata only: exit code or signal, never output.
                let (outcome, success) = match &result {
                    Ok(status) => (
                        format!(
                            "code={} success={}",
                            status
                                .code()
                                .map(|code| code.to_string())
                                .unwrap_or_else(|| "signal".to_string()),
                            status.success(),
                        ),
                        status.success(),
                    ),
                    Err(error) => {
                        let detail: String = error.to_string().chars().take(128).collect();
                        (format!("wait failed: {detail}"), false)
                    }
                };
                let outcome: String = outcome.chars().take(256).collect();
                crate::debug::record(
                    "plugin.process.exit",
                    &[("server", server), ("outcome", outcome.as_str())],
                    &[("success", u64::from(success))],
                );
            }
            if let Ok(status) = result {
                exit_tx.send_replace(Some(ProcessExit {
                    status,
                    observed_at: Instant::now(),
                }));
            }
        });
        let child = Self {
            pid,
            kill: Some(kill),
            process_exit,
            process_task: Some(process_task),
            writer,
            output_reader: None,
            output_reader_result: None,
            stderr_view: stderr.view(),
            stderr: Some(stderr),
            policy,
            labels,
        };
        Ok((child, stdout))
    }

    fn set_output_reader(&mut self, reader: tokio::task::JoinHandle<Result<()>>) {
        self.output_reader = Some(reader);
    }

    pub fn writer(&self) -> NativeWriter {
        self.writer.clone()
    }

    /// The actual native child PID; birth and custody are verified by the host.
    pub fn pid(&self) -> Option<u32> {
        self.pid
    }

    pub(crate) fn process_exit_signal(&self) -> watch::Receiver<Option<ProcessExit>> {
        self.process_exit.clone()
    }

    /// True only after the owned child waiter observed its OS exit status.
    pub fn process_exit_observed(&self) -> bool {
        self.process_exit.borrow().is_some()
    }

    /// Wait for the owned child waiter to observe its OS exit without
    /// terminating the child or imposing a deadline.
    pub async fn wait_for_process_exit(&mut self) -> Result<ExitStatus> {
        self.wait_process_exit().await
    }

    pub fn stderr_snapshot(&self) -> StderrSnapshot {
        self.stderr_view.snapshot()
    }

    pub fn stderr_view(&self) -> StderrView {
        self.stderr_view.clone()
    }

    pub fn diagnostic_error(&self, error: Error) -> Error {
        harness_diagnostic(error, &self.policy, Some(self.stderr_snapshot()))
    }

    /// Wait for the single stdout reader to finish; a timeout leaves that same
    /// reader running so a later wait can observe its completion without reuse.
    pub async fn await_output_drained(&mut self, deadline: Instant) -> Result<()> {
        let result = self.await_stdout_drained(deadline).await;
        if let Some(stderr) = self.stderr.take() {
            let _ = stderr.finish(deadline).await;
        }
        result.map_err(|error| self.diagnostic_error(error))
    }

    async fn await_stdout_drained(&mut self, deadline: Instant) -> Result<()> {
        self.await_stdout_drained_until(Some(deadline)).await
    }

    async fn await_stdout_drained_until(&mut self, deadline: Option<Instant>) -> Result<()> {
        if let Some(result) = &self.output_reader_result {
            return result.clone();
        }
        let reader_result = {
            let reader = self.output_reader.as_mut().ok_or_else(|| {
                Error::new(
                    ErrorCode::Unknown,
                    format!("{} stdout reader is unavailable", self.labels.short),
                )
            })?;
            if reader.is_finished() {
                (&mut *reader).await
            } else if let Some(deadline) = deadline {
                match timeout_at(deadline, reader).await {
                    Ok(result) => result,
                    Err(_) => {
                        return Err(Error::new(
                            ErrorCode::Unknown,
                            format!(
                                "{} stdout reader did not drain before its deadline",
                                self.labels.short
                            ),
                        ));
                    }
                }
            } else {
                (&mut *reader).await
            }
        };
        let result = match reader_result {
            Ok(result) => result,
            Err(error) => Err(Error::new(
                ErrorCode::Unknown,
                format!("{} stdout reader task failed: {error}", self.labels.short),
            )),
        };
        drop(self.output_reader.take());
        self.output_reader_result = Some(result.clone());
        result
    }

    fn process_exit_status(&self) -> Result<Option<ExitStatus>> {
        read_process_exit(&self.process_exit, self.labels.short)
    }

    async fn wait_process_exit(&mut self) -> Result<ExitStatus> {
        loop {
            if let Some(status) = self.process_exit_status()? {
                return Ok(status);
            }
            if self.process_exit.changed().await.is_err() {
                // Closed without a prior observed change. Reread the
                // retained final value before concluding unknown.
                if let Some(status) = self.process_exit.borrow().as_ref().map(|exit| exit.status) {
                    return Ok(status);
                }
                return Err(Error::new(
                    ErrorCode::Unknown,
                    format!("{} process exit could not be confirmed", self.labels.short),
                ));
            }
        }
    }

    /// Close native input and wait for exit and its output tail. Custody
    /// remains with the caller if the graceful close cannot be confirmed.
    pub async fn close_gracefully(
        &mut self,
        deadline: Instant,
        drop_input: bool,
    ) -> Result<ExitStatus> {
        if let Some(status) = self.process_exit_status()? {
            self.await_output_drained(deadline).await?;
            return Ok(status);
        }
        self.try_graceful_exit(deadline, drop_input)
            .await?
            .ok_or_else(|| {
                Error::new(
                    ErrorCode::Unknown,
                    format!(
                        "{} graceful process exit could not be confirmed",
                        self.labels.short
                    ),
                )
            })
    }

    async fn try_graceful_exit(
        &mut self,
        deadline: Instant,
        drop_input: bool,
    ) -> Result<Option<ExitStatus>> {
        let close_deadline = (Instant::now() + Duration::from_millis(500)).min(deadline);
        if drop_input {
            let _ = self.writer.shutdown_input(close_deadline).await;
        } else {
            let _ = self.writer.close_input(close_deadline).await;
        }
        let grace_deadline = (Instant::now() + Duration::from_secs(2)).min(deadline);
        match timeout_at(grace_deadline, self.wait_process_exit()).await {
            Ok(Ok(status)) => {
                self.await_output_drained(deadline).await?;
                Ok(Some(status))
            }
            _ => Ok(None),
        }
    }

    /// Flush input, then end the owned process. The graceful close only fires
    /// when the process is still running; the kill path only fires when the
    /// graceful close cannot be confirmed.
    pub async fn terminate(&mut self, force: bool, deadline: Instant) -> Result<ExitStatus> {
        self.terminate_inner(force, deadline, false).await
    }

    /// Drop stdin so the child really sees EOF, then end the owned process.
    /// Same sequence as [`NativeChild::terminate`], but the graceful close
    /// delivers EOF instead of only flushing.
    pub async fn terminate_dropping_input(
        &mut self,
        force: bool,
        deadline: Instant,
    ) -> Result<ExitStatus> {
        self.terminate_inner(force, deadline, true).await
    }

    async fn terminate_inner(
        &mut self,
        force: bool,
        deadline: Instant,
        drop_input: bool,
    ) -> Result<ExitStatus> {
        if let Some(status) = self.process_exit_status()? {
            self.await_output_drained(deadline).await?;
            return Ok(status);
        }

        if !force && let Some(status) = self.try_graceful_exit(deadline, drop_input).await? {
            return Ok(status);
        }

        if let Some(status) = self.process_exit_status()? {
            self.await_output_drained(deadline).await?;
            return Ok(status);
        }

        if Instant::now() >= deadline {
            return Err(Error::new(
                ErrorCode::Unknown,
                format!(
                    "{} process termination outcome is unknown",
                    self.labels.short
                ),
            ));
        }
        if let Some(kill) = self.kill.take() {
            let _ = kill.send(());
        }
        let status = timeout_at(deadline, self.wait_process_exit())
            .await
            .map_err(|_| {
                Error::new(
                    ErrorCode::Unknown,
                    format!("{} process exit could not be confirmed", self.labels.short),
                )
            })??;
        self.await_output_drained(deadline).await?;
        Ok(status)
    }
}

impl Drop for NativeChild {
    fn drop(&mut self) {
        // Fence every cloned writer (and, via the shared flag, the pending
        // router) before aborting either task: fresh writes are refused
        // `native_not_dispatched`, already-written calls stay Unknown.
        self.writer.mark_reader_closed();
        if let Some(reader) = &self.output_reader {
            reader.abort();
        }
        if let Some(process) = self.process_task.take() {
            process.abort();
        }
        // StderrCapture owns and cancels its reader; client views cannot keep it alive.
    }
}

async fn wait_writer_unavailable(signal: &mut watch::Receiver<bool>) {
    loop {
        if *signal.borrow() || signal.changed().await.is_err() {
            return;
        }
    }
}

impl NativeWriter {
    pub fn new(stdin: ChildStdin, labels: NativeLabels) -> Self {
        let (unavailable, _) = watch::channel(false);
        Self {
            writer: Arc::new(tokio::sync::Mutex::new(Some(FramedWrite::new(
                stdin,
                LinesCodec::new(),
            )))),
            process_exited: Arc::new(AtomicBool::new(false)),
            reader_closed: Arc::new(AtomicBool::new(false)),
            unavailable,
            labels,
        }
    }

    /// Mark the stdout reader fatally ended (EOF, codec/UTF-8/IO fault,
    /// oversize without a proven line boundary, or exit-drain deadline).
    /// Future writes are refused before dispatch; in-flight writes already
    /// queued keep their unknown outcome through the pending calls.
    pub fn mark_reader_closed(&self) {
        self.reader_closed.store(true, Ordering::Release);
        self.unavailable.send_replace(true);
    }

    pub fn reader_closed(&self) -> bool {
        self.reader_closed.load(Ordering::Acquire)
    }

    /// The shared reader-closed flag. `PendingCalls` is bound to the same
    /// flag so writer fencing and response-router closure are one boundary.
    pub(crate) fn reader_closed_flag(&self) -> Arc<AtomicBool> {
        Arc::clone(&self.reader_closed)
    }

    fn mark_process_exited(&self) {
        self.process_exited.store(true, Ordering::Release);
        if let Ok(mut writer) = self.writer.try_lock() {
            *writer = None;
        }
        self.unavailable.send_replace(true);
    }

    /// True once the owned child waiter finished (exit or wait error)
    /// and fenced input. Conservative input unavailability only; it does
    /// NOT prove an OS exit. Protocol layers use it to distinguish an
    /// unavailable destination (unknown) from a live pre-dispatch
    /// refusal (rejected).
    pub fn process_unavailable(&self) -> bool {
        self.process_exited.load(Ordering::Acquire)
    }

    /// One already-encoded frame. Raw errors: the protocol layer maps them
    /// through its own diagnostics. Only a queued write proves dispatch; a
    /// lost write is unknown, never silently dropped.
    pub async fn send(&self, encoded: String, deadline: Instant) -> Result<()> {
        if self.process_exited.load(Ordering::Acquire) {
            return Err(self.process_exited_error());
        }
        if self.reader_closed() {
            return Err(self.reader_closed_error());
        }
        let mut writer = match timeout_at(deadline, self.writer.lock()).await {
            Ok(writer) => writer,
            Err(_) => {
                return Err(Error::new(
                    ErrorCode::NativeNotDispatched,
                    format!(
                        "{} write deadline elapsed before dispatch",
                        self.labels.short
                    ),
                ));
            }
        };
        if self.process_exited.load(Ordering::Acquire) {
            *writer = None;
            return Err(self.process_exited_error());
        }
        if self.reader_closed() {
            return Err(self.reader_closed_error());
        }
        let Some(writer) = writer.as_mut() else {
            return Err(Error::new(
                ErrorCode::NativeNotDispatched,
                format!(
                    "{} stdin is shut down; write was not dispatched",
                    self.labels.short
                ),
            ));
        };
        if Instant::now() >= deadline {
            return Err(Error::new(
                ErrorCode::NativeNotDispatched,
                format!(
                    "{} write deadline elapsed before dispatch",
                    self.labels.short
                ),
            ));
        }
        match timeout_at(deadline, writer.send(encoded)).await {
            Ok(Ok(())) => Ok(()),
            Ok(Err(_)) | Err(_) => Err(Error::new(
                ErrorCode::Unknown,
                format!("{} write outcome is unknown", self.labels.server),
            )),
        }
    }

    /// Send a metadata request while the owned native child is alive. Process
    /// exit or fatal reader closure cancels a blocked pipe write; any partial
    /// write keeps the dispatch outcome unknown.
    pub async fn send_wait(&self, encoded: String) -> Result<()> {
        if self.process_unavailable() {
            return Err(self.process_exited_error());
        }
        if self.reader_closed() {
            return Err(self.reader_closed_error());
        }
        let mut unavailable = self.unavailable.subscribe();
        let mut writer = tokio::select! {
            biased;
            writer = self.writer.lock() => writer,
            _ = wait_writer_unavailable(&mut unavailable) => {
                return Err(if self.process_unavailable() {
                    self.process_exited_error()
                } else if self.reader_closed() {
                    self.reader_closed_error()
                } else {
                    Error::new(ErrorCode::Unknown, format!(
                        "{} input transport became unavailable before dispatch", self.labels.server
                    ))
                });
            }
        };
        if self.process_unavailable() {
            *writer = None;
            return Err(self.process_exited_error());
        }
        if self.reader_closed() {
            return Err(self.reader_closed_error());
        }
        let Some(framed) = writer.as_mut() else {
            return Err(Error::new(
                ErrorCode::NativeNotDispatched,
                format!(
                    "{} stdin is shut down; write was not dispatched",
                    self.labels.short
                ),
            ));
        };
        let sent = tokio::select! {
            biased;
            sent = framed.send(encoded) => Some(sent),
            _ = wait_writer_unavailable(&mut unavailable) => None,
        };
        match sent {
            Some(Ok(())) => Ok(()),
            Some(Err(_)) => Err(Error::new(
                ErrorCode::Unknown,
                format!("{} write outcome is unknown", self.labels.server),
            )),
            None => {
                // The line may have been partly written. Drop its buffered
                // remainder so cleanup cannot flush it to a surviving child.
                *writer = None;
                Err(Error::new(
                    ErrorCode::Unknown,
                    format!("{} write outcome is unknown", self.labels.server),
                ))
            }
        }
    }

    fn process_exited_error(&self) -> Error {
        Error::new(
            ErrorCode::NativeNotDispatched,
            format!("{} process exited before input dispatch", self.labels.short),
        )
    }

    fn reader_closed_error(&self) -> Error {
        Error::new(
            ErrorCode::NativeNotDispatched,
            format!(
                "{} response reader closed before input dispatch",
                self.labels.short
            ),
        )
    }

    /// Flush input. This does not close the pipe: the stdin handle stays
    /// queued until [`NativeWriter::shutdown_input`] drops it.
    pub async fn close_input(&self, deadline: Instant) -> Result<()> {
        let mut writer = match timeout_at(deadline, self.writer.lock()).await {
            Ok(writer) => writer,
            Err(_) => {
                return Err(Error::new(
                    ErrorCode::NativeNotDispatched,
                    format!(
                        "{} input close deadline elapsed before dispatch",
                        self.labels.short
                    ),
                ));
            }
        };
        let Some(writer) = writer.as_mut() else {
            return Ok(());
        };
        if Instant::now() >= deadline {
            return Err(Error::new(
                ErrorCode::NativeNotDispatched,
                format!(
                    "{} input close deadline elapsed before dispatch",
                    self.labels.short
                ),
            ));
        }
        match timeout_at(deadline, SinkExt::<String>::close(writer)).await {
            Ok(Ok(())) => Ok(()),
            Ok(Err(_)) | Err(_) => Err(Error::new(
                ErrorCode::Unknown,
                format!("{} input close outcome is unknown", self.labels.server),
            )),
        }
    }

    /// Flush input and drop the stdin handle so the child really sees EOF.
    /// Idempotent: input stays shut. The flush result is irrelevant — after
    /// the drop the pipe is closed either way.
    pub async fn shutdown_input(&self, deadline: Instant) -> Result<()> {
        let mut guard = match timeout_at(deadline, self.writer.lock()).await {
            Ok(guard) => guard,
            Err(_) => {
                return Err(Error::new(
                    ErrorCode::NativeNotDispatched,
                    format!(
                        "{} input shutdown deadline elapsed before dispatch",
                        self.labels.short
                    ),
                ));
            }
        };
        let Some(writer) = guard.as_mut() else {
            return Ok(());
        };
        let _ = timeout_at(deadline, SinkExt::<String>::close(writer)).await;
        *guard = None;
        Ok(())
    }
}

impl PendingCalls {
    pub fn new(id_prefix: &'static str, labels: NativeLabels, closed: Arc<AtomicBool>) -> Self {
        Self {
            calls: Arc::new(StdMutex::new(HashMap::new())),
            next_id: Arc::new(AtomicU64::new(0)),
            closed,
            id_prefix,
            labels,
        }
    }

    pub fn mint_id(&self) -> Result<String> {
        let sequence = self
            .next_id
            .try_update(Ordering::Relaxed, Ordering::Relaxed, |id| id.checked_add(1))
            .map_err(|_| {
                Error::new(
                    ErrorCode::Internal,
                    format!("{} request id space exhausted", self.labels.short),
                )
            })?;
        Ok(format!("{}-{sequence}", self.id_prefix))
    }

    /// Register one pending reply; the guard unregisters it unless the reply
    /// arrives first.
    pub fn insert(
        &self,
        id: String,
        method: &str,
        request_bytes: usize,
    ) -> (PendingGuard, oneshot::Receiver<Result<Value>>) {
        let (response_tx, response_rx) = oneshot::channel();
        self.calls.lock_recover().insert(
            id.clone(),
            PendingEntry {
                sender: response_tx,
                method: method.to_owned(),
                request_bytes,
                started: std::time::Instant::now(),
            },
        );
        (
            PendingGuard {
                pending: self.clone(),
                id,
            },
            response_rx,
        )
    }

    pub fn route(&self, key: &str, result: Result<Value>, response_bytes: usize) {
        let entry = self.calls.lock_recover().remove(key);
        if let Some(entry) = entry {
            // One metadata-only debug record per correlated native reply:
            // method, direction, both sizes, latency, success. Never frame
            // content, prompts or output.
            let elapsed_ms = entry.started.elapsed().as_millis().min(u64::MAX as u128) as u64;
            crate::debug::record(
                "plugin.frame",
                &[("method", entry.method.as_str()), ("direction", "in")],
                &[
                    ("elapsed_ms", elapsed_ms),
                    (
                        "request_bytes",
                        entry.request_bytes.min(u64::MAX as usize) as u64,
                    ),
                    (
                        "response_bytes",
                        response_bytes.min(u64::MAX as usize) as u64,
                    ),
                    ("ok", u64::from(result.is_ok())),
                ],
            );
            let _ = entry.sender.send(result);
        }
    }

    /// Whether the reader fatally ended and registration is closed. Future
    /// registrations are refused by the writer boundary before dispatch.
    pub fn is_closed(&self) -> bool {
        self.closed.load(Ordering::Acquire)
    }

    /// Fatal reader end: atomically close registration and fail every
    /// pending call Unknown. A registration racing this call either lands
    /// before the drain (and is failed Unknown) or after it (and its write
    /// is refused `native_not_dispatched` by the closed writer boundary).
    pub fn fail_all(&self, error: Error) {
        let pending = {
            let mut pending = self.calls.lock_recover();
            self.closed.store(true, Ordering::Release);
            std::mem::take(&mut *pending)
        };
        for (_, entry) in pending {
            let _ = entry.sender.send(Err(error.clone()));
        }
    }

    /// Record-local fault: fail only the currently pending calls Unknown and
    /// keep registration open so the same reader routes later records.
    fn fail_current(&self, error: Error) {
        let pending = {
            let mut pending = self.calls.lock_recover();
            std::mem::take(&mut *pending)
        };
        for (_, entry) in pending {
            let _ = entry.sender.send(Err(error.clone()));
        }
    }
}

impl Drop for PendingGuard {
    fn drop(&mut self) {
        self.pending.calls.lock_recover().remove(&self.id);
    }
}

/// Outbound JSON-RPC envelopes shared by every native stdio client (the
/// JSON-RPC host and the Antigravity ACP client write the same frames).
#[derive(Serialize)]
pub struct OutboundRequest<'a> {
    pub jsonrpc: &'static str,
    pub id: String,
    pub method: &'a str,
    pub params: Value,
}

#[derive(Serialize)]
pub struct OutboundNotification<'a> {
    pub jsonrpc: &'static str,
    pub method: &'a str,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub params: Option<Value>,
}

#[derive(Serialize)]
pub struct OutboundResponse {
    pub jsonrpc: &'static str,
    pub id: Value,
    pub error: NativeRpcError,
}

/// One agent-to-client success answer. The id is written verbatim:
/// JSON-RPC ids are not necessarily strings.
#[derive(Serialize)]
pub struct OutboundResult {
    pub jsonrpc: &'static str,
    pub id: Value,
    pub result: Value,
}

#[derive(Serialize)]
pub struct NativeRpcError {
    pub code: i64,
    pub message: &'static str,
}

pub fn encode_frame(server: &'static str, message: &impl Serialize) -> Result<String> {
    let encoded = serde_json::to_string(message).map_err(|_| {
        Error::new(
            ErrorCode::NativeEncode,
            format!("{server} frame could not be encoded"),
        )
    })?;
    if encoded.len().saturating_add(1) > MAX_FRAME_BYTES {
        return Err(Error::new(
            ErrorCode::FrameTooLarge,
            format!("{server} frame exceeds 1 MiB"),
        ));
    }
    Ok(encoded)
}

type OversizedNotification<Frame> = Option<(&'static str, fn(OversizedFrame) -> Frame)>;

/// Spawn a native child with its stdout pump armed in one step: process
/// birth, the correlated-call map, the bounded frame queue, the stream-state
/// watch and the reader task handed back for drain ownership. Both protocol
/// layers (JSON-RPC and stream-json) use this so the wiring exists exactly
/// once; each builds its own client over the returned writer/pending pair.
/// The caller selects its pump mode explicitly and passes its
/// static known-method allowlist for oversized-frame diagnosis: only these
/// exact method names are ever recorded, everything else is omitted.
/// Fenced event consumers may map record-local faults into this same ordered
/// queue. Other consumers keep their existing watch-only fault contract.
/// An adapter may also nominate a JSON-RPC notification to discard and report
/// in order when an oversized record ends at a newline.
#[allow(
    clippy::too_many_arguments,
    reason = "The operation's distinct inputs remain explicit at its established call boundary."
)]
pub async fn spawn_pumped<Frame, Classify>(
    launch: NativeLaunch,
    policy: SecretPolicy,
    labels: NativeLabels,
    id_prefix: &'static str,
    mode: PumpMode,
    known_methods: &'static [&'static str],
    classify: Classify,
    ordered_fault: Option<fn(NativeStreamFault) -> Frame>,
    oversized_notification: OversizedNotification<Frame>,
) -> Result<(
    NativeChild,
    PendingCalls,
    NativeFrameReceiver<Frame>,
    watch::Receiver<StreamState>,
)>
where
    Frame: Send + 'static,
    Classify: FnMut(Value) -> PumpAction<Frame> + Send + 'static,
{
    let (mut transport, stdout) = NativeChild::spawn(launch, policy, labels).await?;
    let process_exit = transport.process_exit_signal();
    let pending = PendingCalls::new(id_prefix, labels, transport.writer().reader_closed_flag());
    let (frame_tx, frame_rx) = mpsc::channel(NATIVE_EVENT_QUEUE);
    let (request_tx, request_rx) = mpsc::unbounded_channel();
    let (stream_tx, stream_rx) = watch::channel(StreamState::Open);
    let output_reader = tokio::spawn(pump_framed_lines(
        stdout,
        frame_tx,
        request_tx,
        stream_tx,
        pending.clone(),
        transport.writer(),
        process_exit,
        mode,
        known_methods,
        classify,
        ordered_fault,
        oversized_notification,
    ));
    transport.set_output_reader(output_reader);
    Ok((
        transport,
        pending,
        NativeFrameReceiver {
            queues: Box::new(NativeFrameQueues {
                frames: frame_rx,
                requests: request_rx,
                frame_pending: None,
                request_pending: None,
            }),
        },
        stream_rx,
    ))
}

fn finish_exit_drain_deadline(
    overflowed: bool,
    stream: &watch::Sender<StreamState>,
    pending: &PendingCalls,
    writer: &NativeWriter,
    server: &str,
    recorded_fault: bool,
) -> Result<()> {
    writer.mark_reader_closed();
    if overflowed {
        stream.send_replace(StreamState::Overflow);
        let error = Error::new(
            ErrorCode::Unknown,
            format!("{server} event queue overflowed before exit drain ended"),
        );
        pending.fail_all(error.clone());
        return Err(error);
    }
    // Keep a sticky record-local fault: drain must not erase it with a
    // Drain overwrite before a busy consumer observes it.
    if !recorded_fault {
        stream.send_replace(StreamState::Malformed(NativeStreamFault::Drain));
    }
    pending.fail_all(Error::new(
        ErrorCode::Unknown,
        format!("{server} stdout remained open after its process exit drain deadline"),
    ));
    // The owner sees `Malformed` and records the uncovered-tail gap.
    Ok(())
}

enum HeldSend {
    Sent,
    Closed,
    DeadlineOverflow,
}

/// Wait for queue space for one held frame. Respects receiver closure and
/// the existing exit-drain deadline; never touches the line reader.
/// Delivery is attempted first with synchronous `try_send` (deterministic:
/// `Sent`/`Closed`/`Full` with the exact frame returned); the deadline
/// applies only once the queue is proven full and the bounded async wait
/// begins. Polling `send` once (`now_or_never`) is not a substitute: its
/// `Pending` can follow capacity acquisition under the cooperative budget.
async fn send_held_frame<Frame>(
    frames: &mpsc::Sender<Frame>,
    frame: Frame,
    exit_deadline: &mut Option<Instant>,
    process_exit: &mut watch::Receiver<Option<ProcessExit>>,
) -> HeldSend {
    let held = match frames.try_send(frame) {
        Ok(()) => return HeldSend::Sent,
        Err(tokio::sync::mpsc::error::TrySendError::Closed(_)) => return HeldSend::Closed,
        Err(error) => error.into_inner(),
    };
    let mut send = Box::pin(frames.send(held));
    loop {
        match *exit_deadline {
            Some(deadline) => {
                if Instant::now() >= deadline {
                    return HeldSend::DeadlineOverflow;
                }
                tokio::select! {
                    result = &mut send => {
                        return if result.is_err() { HeldSend::Closed } else { HeldSend::Sent };
                    }
                    _ = crate::retry::wait_until(Some(deadline)) => {
                        return HeldSend::DeadlineOverflow;
                    }
                }
            }
            None => {
                tokio::select! {
                    result = &mut send => {
                        return if result.is_err() { HeldSend::Closed } else { HeldSend::Sent };
                    }
                    _ = process_exit.changed() => {
                        *exit_deadline = Some(process_exit.borrow().as_ref().map(|exit| {
                            exit.observed_at + NATIVE_EXIT_DRAIN
                        }).unwrap_or_else(|| Instant::now() + NATIVE_EXIT_DRAIN));
                    }
                }
            }
        }
    }
}

/// What one raw stdout line decode produced. Oversized lines carry bounded
/// envelope metadata only. `lower_bound` is true when the threshold was
/// crossed while the line was still open (no newline yet): the true line is
/// at least this long.
#[derive(Debug)]
enum BoundedLineError {
    Oversized(OversizedFrame),
    Io(std::io::Error),
}

enum BoundedLineItem {
    Text(String),
    DiscardStarted,
    Oversized(OversizedFrame),
}

impl From<std::io::Error> for BoundedLineError {
    fn from(error: std::io::Error) -> Self {
        Self::Io(error)
    }
}

/// Length-checked NDJSON line codec with bounded oversized diagnosis.
/// Lines within the limit decode exactly like [`LinesCodec`] (trailing
/// `\r` stripped, UTF-8 enforced, and a final lone `\r` at EOF ignored).
/// A line over the limit fails at the threshold unless its bounded header
/// identifies an approved opportunistic notification. Those records enter a
/// bounded discard state and are emitted only after the newline proves their
/// boundary; the body is never retained.
struct BoundedLineCodec {
    known_methods: &'static [&'static str],
    skippable_method: Option<&'static str>,
    searched: usize,
    discarding: Option<DiscardingLine>,
}

struct DiscardingLine {
    envelope: OversizedEnvelopeScanner,
    length_bytes: u64,
    deadline: Instant,
}

impl BoundedLineCodec {
    fn new(known_methods: &'static [&'static str], skippable_method: Option<&'static str>) -> Self {
        Self {
            known_methods,
            skippable_method,
            searched: 0,
            discarding: None,
        }
    }

    fn can_skip(&self, detail: &OversizedFrame) -> bool {
        detail.is_jsonrpc_v2()
            && detail.kind() == OversizedFrameKind::Notification
            && detail.method().is_some()
            && detail.method() == self.skippable_method
    }

    fn unfinished_discard(&self, lower_bound: bool) -> Option<OversizedFrame> {
        self.discarding.as_ref().map(|discard| {
            discard.envelope.frame(
                MAX_NATIVE_INBOUND_FRAME_BYTES,
                discard.length_bytes,
                self.known_methods,
                lower_bound,
            )
        })
    }

    fn finish_discard(
        &self,
        discard: DiscardingLine,
    ) -> std::result::Result<Option<BoundedLineItem>, BoundedLineError> {
        let detail = discard.envelope.frame(
            MAX_NATIVE_INBOUND_FRAME_BYTES,
            discard.length_bytes,
            self.known_methods,
            false,
        );
        if discard.envelope.root_closed && self.can_skip(&detail) {
            Ok(Some(BoundedLineItem::Oversized(detail)))
        } else {
            Err(BoundedLineError::Oversized(detail))
        }
    }

    fn decode_content(
        mut content: &[u8],
    ) -> std::result::Result<Option<BoundedLineItem>, BoundedLineError> {
        if let Some(trimmed) = content.strip_suffix(b"\r") {
            content = trimmed;
        }
        std::str::from_utf8(content)
            .map(|valid| Some(BoundedLineItem::Text(valid.to_owned())))
            .map_err(|_| {
                BoundedLineError::Io(std::io::Error::new(
                    std::io::ErrorKind::InvalidData,
                    "native line is not valid UTF-8",
                ))
            })
    }
}

impl Decoder for BoundedLineCodec {
    type Item = BoundedLineItem;
    type Error = BoundedLineError;

    fn decode(
        &mut self,
        src: &mut BytesMut,
    ) -> std::result::Result<Option<BoundedLineItem>, BoundedLineError> {
        let newline = src[self.searched..]
            .iter()
            .position(|byte| *byte == b'\n')
            .map(|offset| self.searched + offset);
        let bytes = newline.map_or(src.len(), |index| index + 1);
        if let Some(mut discard) = self.discarding.take() {
            discard.length_bytes = discard.length_bytes.saturating_add(bytes as u64);
            discard.envelope.feed(&src[..newline.unwrap_or(bytes)]);
            if newline.is_some() {
                let _ = src.split_to(bytes);
                return self.finish_discard(discard);
            }
            src.clear();
            self.discarding = Some(discard);
            return Ok(None);
        }

        if bytes > MAX_NATIVE_INBOUND_FRAME_BYTES {
            self.searched = 0;
            let content = &src[..newline.unwrap_or(bytes)];
            let prefix = content.len().min(OVERSIZED_PREFIX_CAP);
            let mut envelope = OversizedEnvelopeScanner::default();
            envelope.feed(&content[..prefix]);
            let detail = envelope.frame(
                MAX_NATIVE_INBOUND_FRAME_BYTES,
                bytes as u64,
                self.known_methods,
                newline.is_none(),
            );
            if !self.can_skip(&detail) {
                return Err(BoundedLineError::Oversized(detail));
            }
            envelope.feed(&content[prefix..]);
            let discard = DiscardingLine {
                envelope,
                length_bytes: bytes as u64,
                deadline: Instant::now() + OVERSIZED_DISCARD_TIMEOUT,
            };
            if newline.is_some() {
                let _ = src.split_to(bytes);
                return self.finish_discard(discard);
            }
            src.clear();
            self.discarding = Some(discard);
            return Ok(Some(BoundedLineItem::DiscardStarted));
        }

        if let Some(newline) = newline {
            self.searched = 0;
            let line = src.split_to(bytes);
            return Self::decode_content(&line[..newline]);
        }
        self.searched = src.len();
        Ok(None)
    }

    fn decode_eof(
        &mut self,
        src: &mut BytesMut,
    ) -> std::result::Result<Option<BoundedLineItem>, BoundedLineError> {
        if let Some(item) = self.decode(src)? {
            return Ok(Some(item));
        }
        if let Some(detail) = self.unfinished_discard(false) {
            self.discarding = None;
            return Err(BoundedLineError::Oversized(detail));
        }
        self.searched = 0;
        if src.is_empty() || &src[..] == b"\r" {
            src.clear();
            return Ok(None);
        }
        let line = src.split_to(src.len());
        Self::decode_content(&line)
    }
}

async fn next_native_line(
    reader: &mut FramedRead<ChildStdout, BoundedLineCodec>,
) -> Option<std::result::Result<BoundedLineItem, BoundedLineError>> {
    if let Some(deadline) = reader
        .decoder()
        .discarding
        .as_ref()
        .map(|line| line.deadline)
    {
        return match timeout_at(deadline, reader.next()).await {
            Ok(line) => line,
            Err(_) => reader
                .decoder()
                .unfinished_discard(true)
                .map(|detail| Err(BoundedLineError::Oversized(detail))),
        };
    }
    reader.next().await
}

/// Bounded stdout line pump: length-checked NDJSON lines, protocol
/// classification of each parsed record, one overflow gap, and a bounded
/// post-exit drain before any loss conclusion. The classifier owns every
/// protocol decision; the pump owns every transport decision.
#[allow(
    clippy::too_many_arguments,
    reason = "The operation's distinct inputs remain explicit at its established call boundary."
)]
async fn pump_framed_lines<Frame, Classify>(
    stdout: ChildStdout,
    frames: mpsc::Sender<(u64, Frame)>,
    requests: mpsc::UnboundedSender<(u64, Frame)>,
    stream: watch::Sender<StreamState>,
    pending: PendingCalls,
    writer: NativeWriter,
    mut process_exit: watch::Receiver<Option<ProcessExit>>,
    mode: PumpMode,
    known_methods: &'static [&'static str],
    mut classify: Classify,
    ordered_fault: Option<fn(NativeStreamFault) -> Frame>,
    oversized_notification: OversizedNotification<Frame>,
) -> Result<()>
where
    Frame: Send + 'static,
    Classify: FnMut(Value) -> PumpAction<Frame>,
{
    let server = writer.labels.server;
    let mut reader = FramedRead::new(
        stdout,
        BoundedLineCodec::new(
            known_methods,
            oversized_notification.map(|(method, _)| method),
        ),
    );
    let mut overflowed = false;
    let mut best_effort_gap = false;
    let mut exit_deadline = process_exit
        .borrow()
        .as_ref()
        .map(|exit| exit.observed_at + NATIVE_EXIT_DRAIN);
    if exit_deadline.is_none() && process_exit.has_changed().is_err() {
        exit_deadline = Some(Instant::now() + NATIVE_EXIT_DRAIN);
    }
    let mut post_deadline_ready_lines = 0;
    let mut sequence = 0_u64;
    let mut recorded_fault = false;
    loop {
        let line = match exit_deadline {
            Some(deadline) if Instant::now() >= deadline => {
                if post_deadline_ready_lines >= NATIVE_EVENT_QUEUE {
                    return finish_exit_drain_deadline(
                        overflowed,
                        &stream,
                        &pending,
                        &writer,
                        server,
                        recorded_fault,
                    );
                }
                match next_native_line(&mut reader).now_or_never() {
                    Some(line) => {
                        post_deadline_ready_lines += 1;
                        line
                    }
                    None if let Some(detail) = reader.decoder().unfinished_discard(true) => {
                        Some(Err(BoundedLineError::Oversized(detail)))
                    }
                    None => {
                        return finish_exit_drain_deadline(
                            overflowed,
                            &stream,
                            &pending,
                            &writer,
                            server,
                            recorded_fault,
                        );
                    }
                }
            }
            Some(deadline) => {
                tokio::select! {
                    // Prefer ready output while time remains. The loop checks
                    // the deadline before every poll, so continuous output
                    // cannot starve it.
                    biased;
                    line = next_native_line(&mut reader) => line,
                    _ = crate::retry::wait_until(Some(deadline)) => continue,
                }
            }
            None => {
                tokio::select! {
                    line = next_native_line(&mut reader) => line,
                    _ = process_exit.changed() => {
                        exit_deadline = Some(
                            process_exit
                                .borrow()
                                .as_ref()
                                .map(|exit| exit.observed_at + NATIVE_EXIT_DRAIN)
                                .unwrap_or_else(|| Instant::now() + NATIVE_EXIT_DRAIN),
                        );
                        continue;
                    }
                }
            }
        };
        let Some(line) = line else {
            break;
        };
        let line = match line {
            Ok(BoundedLineItem::Text(line)) => line,
            Ok(BoundedLineItem::DiscardStarted) => continue,
            Ok(BoundedLineItem::Oversized(detail)) => {
                if let Some((_, make_frame)) = oversized_notification
                    && !overflowed
                    && frames.try_send((sequence, make_frame(detail))).is_err()
                {
                    overflowed = true;
                    stream.send_replace(StreamState::Overflow);
                }
                sequence = sequence.saturating_add(1);
                continue;
            }
            Err(BoundedLineError::Oversized(detail)) => {
                return Err(mark_stream_malformed(
                    stream,
                    pending,
                    &writer,
                    NativeStreamFault::FrameOversized(detail),
                    &format!(
                        "{server} stream ended on an oversized frame ({})",
                        detail.describe()
                    ),
                ));
            }
            Err(BoundedLineError::Io(error)) => {
                let fault = native_codec_fault(error);
                return Err(mark_stream_malformed(
                    stream,
                    pending,
                    &writer,
                    fault,
                    &format!("{server} line codec failed ({})", fault.describe()),
                ));
            }
        };
        let line_sequence = sequence;
        sequence = sequence.saturating_add(1);
        let value: Value = match serde_json::from_str(&line) {
            Ok(value) => value,
            Err(_) => {
                // Record-local: the bounded UTF-8 line boundary is proven, so
                // record the typed fault, fail current pending Unknown, and
                // keep this same reader routing later well-formed records.
                overflowed = queue_ordered_fault(
                    &frames,
                    ordered_fault,
                    NativeStreamFault::Json,
                    overflowed,
                    line_sequence,
                );
                record_stream_fault(
                    &stream,
                    &pending,
                    NativeStreamFault::Json,
                    &format!("{server} stream contained invalid JSON"),
                );
                recorded_fault = true;
                continue;
            }
        };
        let mut receiver_closed = false;
        // Inbound frame metadata for debug mode: method, direction, size
        // and envelope IDs from the decoded value. Never frame content.
        // The correlated-reply path records latency at routing instead.
        let frame_method = value
            .get("method")
            .and_then(serde_json::Value::as_str)
            .map(|method| method.chars().take(64).collect::<String>());
        let frame_envelope = crate::debug::envelope_ids(&value);
        let frame_bytes = line.len();
        let action = classify(value);
        match action {
            PumpAction::Request(frame) => {
                {
                    let mut refs: Vec<(&str, &str)> = Vec::with_capacity(3 + frame_envelope.len());
                    refs.push(("method", frame_method.as_deref().unwrap_or("event")));
                    refs.push(("direction", "in"));
                    for (name, id) in &frame_envelope {
                        refs.push((*name, id.as_str()));
                    }
                    crate::debug::record(
                        "plugin.frame",
                        &refs,
                        &[("frame_bytes", frame_bytes.min(u64::MAX as usize) as u64)],
                    );
                }
                if requests.send((line_sequence, frame)).is_err() {
                    receiver_closed = true;
                }
            }
            PumpAction::Emit(frame) => {
                {
                    let mut refs: Vec<(&str, &str)> = Vec::with_capacity(3 + frame_envelope.len());
                    refs.push(("method", frame_method.as_deref().unwrap_or("event")));
                    refs.push(("direction", "in"));
                    for (name, id) in &frame_envelope {
                        refs.push((*name, id.as_str()));
                    }
                    crate::debug::record(
                        "plugin.frame",
                        &refs,
                        &[("frame_bytes", frame_bytes.min(u64::MAX as usize) as u64)],
                    );
                }
                if !overflowed {
                    match mode {
                        PumpMode::LossyOverflow => {
                            if frames.try_send((line_sequence, frame)).is_err() {
                                overflowed = true;
                                stream.send_replace(StreamState::Overflow);
                            }
                        }
                        PumpMode::LosslessBackpressure => {
                            match send_held_frame(
                                &frames,
                                (line_sequence, frame),
                                &mut exit_deadline,
                                &mut process_exit,
                            )
                            .await
                            {
                                HeldSend::Sent => {}
                                HeldSend::Closed => receiver_closed = true,
                                HeldSend::DeadlineOverflow => overflowed = true,
                            }
                        }
                    }
                }
            }
            PumpAction::BestEffort(frame) => {
                // Reserve half the native queue for exact lifecycle facts.
                // Preview pressure must never fence the native stream.
                best_effort_gap = overflowed
                    || frames.capacity() <= frames.max_capacity() / 2
                    || frames
                        .try_send((line_sequence, frame(best_effort_gap)))
                        .is_err();
            }
            PumpAction::Route { key, result } => {
                pending.route(&key, result, line.len());
            }
            PumpAction::Malformed(message) => {
                // Record-local envelope fault: same bounded-line boundary as
                // invalid JSON above; record typed fault, fail current
                // pending Unknown, continue with later well-formed records.
                overflowed = queue_ordered_fault(
                    &frames,
                    ordered_fault,
                    NativeStreamFault::Envelope,
                    overflowed,
                    line_sequence,
                );
                record_stream_fault(&stream, &pending, NativeStreamFault::Envelope, &message);
                recorded_fault = true;
            }
            PumpAction::Skip => {}
        }
        if receiver_closed {
            // The frame consumer is gone; stop like EOF so pending calls
            // fail honestly below instead of waiting forever.
            break;
        }
    }

    if overflowed {
        writer.mark_reader_closed();
        stream.send_replace(StreamState::Overflow);
        let error = Error::new(
            ErrorCode::Unknown,
            format!("{server} event queue overflowed before stdout reached EOF"),
        )
        .with_where(NATIVE_QUEUE_OVERFLOW_AT_EOF);
        pending.fail_all(error.clone());
        return Err(error);
    }

    writer.mark_reader_closed();
    // Sticky fault: EOF must not overwrite a recorded record-local fault
    // with Closed before a busy consumer observes it (planned-stop
    // consumers suppress Closed gaps, which would erase the fault).
    if !recorded_fault {
        stream.send_replace(StreamState::Closed);
    }
    pending.fail_all(Error::new(
        ErrorCode::Unknown,
        format!("{server} stream closed while an outcome may be pending"),
    ));
    Ok(())
}

/// A fenced terminal response shares this queue with its preceding updates.
/// Put record-local faults on that same boundary before publishing the watch,
/// so the consumer never applies a later fault to an earlier terminal. If the
/// marker cannot fit, preserve the queued prefix and suppress subsequent emits.
fn queue_ordered_fault<Frame>(
    frames: &mpsc::Sender<(u64, Frame)>,
    make_frame: Option<fn(NativeStreamFault) -> Frame>,
    fault: NativeStreamFault,
    overflowed: bool,
    sequence: u64,
) -> bool {
    overflowed || make_frame.is_some_and(|make| frames.try_send((sequence, make(fault))).is_err())
}

fn native_codec_fault(error: std::io::Error) -> NativeStreamFault {
    if error.kind() == std::io::ErrorKind::InvalidData {
        NativeStreamFault::FrameInvalidData
    } else {
        NativeStreamFault::FrameIo
    }
}

fn mark_stream_malformed(
    stream: watch::Sender<StreamState>,
    pending: PendingCalls,
    writer: &NativeWriter,
    fault: NativeStreamFault,
    message: &str,
) -> Error {
    writer.mark_reader_closed();
    stream.send_replace(StreamState::Malformed(fault));
    let error = Error::new(ErrorCode::Unknown, message);
    pending.fail_all(error.clone());
    error
}

/// Record-local fault: typed fault becomes the stream state (gap recorded by
/// the consumer), current pending calls fail Unknown, registration stays
/// open and the same reader continues with later well-formed records.
fn record_stream_fault(
    stream: &watch::Sender<StreamState>,
    pending: &PendingCalls,
    fault: NativeStreamFault,
    message: &str,
) {
    stream.send_replace(StreamState::Malformed(fault));
    pending.fail_current(Error::new(ErrorCode::Unknown, message));
}
