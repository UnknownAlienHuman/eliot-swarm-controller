//! The CLI owns these streams. Process and MCP protocols keep their own IO.
use super::{args::ColorChoice, support::Failure};
use eliot_client::MAX_RPC_FRAME_BYTES;
use eliot_core::ErrorCode;
use eliot_core::{MAX_STDERR_DIAGNOSTIC_BYTES, StderrDiagnostic, bound_stderr_diagnostics};
use serde_json::{Value, json};
use std::{
    fmt,
    io::{self, IsTerminal, Write},
    sync::{Mutex, OnceLock},
};

macro_rules! outln {
    () => {
        $crate::cli::render::human(format_args!(""), true)
    };
    ($($arg:tt)*) => {
        $crate::cli::render::human(format_args!($($arg)*), true)
    };
}

macro_rules! out {
    ($($arg:tt)*) => {
        $crate::cli::render::human(format_args!($($arg)*), false)
    };
}

macro_rules! diag {
    ($($arg:tt)*) => {
        $crate::cli::render::diagnostic(format_args!($($arg)*))
    };
}

#[derive(Default)]
struct State {
    mutation: Option<Mutation>,
    output_error: Option<OutputError>,
    stderr_failed: bool,
}

struct Renderer {
    json: bool,
    stderr_color: bool,
    state: Mutex<State>,
}

#[derive(Clone)]
struct Mutation {
    id: String,
    observed: Option<Value>,
}

struct OutputError {
    stream: &'static str,
    error: io::Error,
}

static RENDERER: OnceLock<Renderer> = OnceLock::new();

pub(crate) fn configure(json: bool, color: ColorChoice) {
    let stderr_color = !json
        && io::stderr().is_terminal()
        && match color {
            ColorChoice::Always => true,
            ColorChoice::Never => false,
            ColorChoice::Auto => std::env::var_os("NO_COLOR").is_none(),
        };
    RENDERER.get_or_init(|| Renderer {
        json,
        stderr_color,
        state: Mutex::new(State::default()),
    });
}

fn renderer() -> &'static Renderer {
    RENDERER.get().expect("CLI output was configured at entry")
}

fn state() -> std::sync::MutexGuard<'static, State> {
    renderer()
        .state
        .lock()
        .unwrap_or_else(std::sync::PoisonError::into_inner)
}

fn escape(text: &str, multiline: bool) -> String {
    let mut escaped = String::with_capacity(text.len());
    for c in text.chars() {
        if (c.is_control() && !(multiline && matches!(c, '\n' | '\t')))
            || matches!(c, '\u{061c}' | '\u{200e}'..='\u{200f}' | '\u{202a}'..='\u{202e}' | '\u{2066}'..='\u{206f}')
        {
            escaped.extend(c.escape_default());
        } else {
            escaped.push(c);
        }
    }
    escaped
}

fn text_frame(text: &str, newline: bool, multiline: bool) -> Vec<u8> {
    let mut frame = escape(text, multiline).into_bytes();
    if newline {
        frame.push(b'\n');
    }
    frame
}

fn json_frame(value: &impl serde::Serialize, limit: usize) -> io::Result<Vec<u8>> {
    let mut bytes = serde_json::to_vec(value).map_err(io::Error::other)?;
    if bytes.len() >= limit {
        return Err(io::Error::other("output record exceeds its byte limit"));
    }
    bytes.push(b'\n');
    Ok(bytes)
}

fn write_frame(mut writer: impl Write, frame: &[u8]) -> io::Result<()> {
    writer.write_all(frame)?;
    writer.flush()
}

fn stdout(frame: io::Result<Vec<u8>>) {
    if state().output_error.is_none()
        && let Err(error) = frame.and_then(|frame| write_frame(io::stdout().lock(), &frame))
    {
        state().output_error.get_or_insert(OutputError {
            stream: "stdout",
            error,
        });
    }
}

fn stderr(frame: io::Result<Vec<u8>>) -> io::Result<()> {
    if state().stderr_failed {
        return Err(io::Error::new(
            io::ErrorKind::BrokenPipe,
            "stderr is closed",
        ));
    }
    let result = frame.and_then(|frame| write_frame(io::stderr().lock(), &frame));
    if result.is_err() {
        state().stderr_failed = true;
    }
    result
}

fn write_diagnostic(frame: io::Result<Vec<u8>>) {
    if let Err(error) = stderr(frame) {
        state().output_error.get_or_insert(OutputError {
            stream: "stderr",
            error,
        });
    }
}

pub(super) fn human(args: fmt::Arguments<'_>, newline: bool) {
    if !renderer().json {
        stdout(Ok(text_frame(&args.to_string(), newline, false)));
    }
}

pub(super) fn multiline(text: &str, newline: bool) {
    if !renderer().json {
        stdout(Ok(text_frame(text, newline, true)));
    }
}

pub(crate) fn local_output(text: &[u8]) {
    stdout(Ok(text.to_vec()));
}

pub(super) fn value(value: &Value, machine: bool) {
    observe(value);
    stdout(value_frame(value, machine));
}

pub(super) fn reply(
    response: impl serde::Serialize,
    machine: bool,
    invalid_response: &'static str,
) -> Result<(), Failure> {
    let response = serde_json::to_value(response).map_err(|_| Failure::new(4, invalid_response))?;
    value(&response, machine);
    Ok(())
}

pub(super) fn read_json(value: &impl serde::Serialize) {
    stdout(json_frame(value, MAX_RPC_FRAME_BYTES));
}

fn value_frame(value: &Value, machine: bool) -> io::Result<Vec<u8>> {
    if machine {
        json_frame(value, MAX_RPC_FRAME_BYTES)
    } else {
        serde_json::to_string_pretty(value)
            .map(|text| text_frame(&text, true, true))
            .map_err(io::Error::other)
    }
}

pub(crate) fn diagnostic(args: fmt::Arguments<'_>) {
    let message = args.to_string();
    let frame = if renderer().json {
        json_frame(
            &json!({"version":1, "type":"diagnostic", "level":"info", "message":message}),
            MAX_STDERR_DIAGNOSTIC_BYTES,
        )
    } else {
        Ok(text_frame(&message, true, false))
    };
    write_diagnostic(frame);
}

pub(super) fn mutation_id(id: &str) -> eliot_core::Result<()> {
    let frame = if renderer().json {
        json_frame(
            &json!({"version":1, "type":"mutation_id", "id":id}),
            MAX_RPC_FRAME_BYTES,
        )
    } else {
        Ok(text_frame(&format!("id={id}"), true, false))
    };
    stderr(frame).map_err(|error| {
        eliot_core::Error::new(
            ErrorCode::Unavailable,
            format!("cannot write or flush mutation id: {error}"),
        )
        .with_where("cli.output.mutation_id")
    })?;
    state().mutation = Some(Mutation {
        id: id.to_owned(),
        observed: None,
    });
    Ok(())
}

pub(super) fn observe(value: &Value) {
    if let Some(mutation) = state().mutation.as_mut() {
        let mut status = serde_json::Map::new();
        for name in ["state", "outcome", "pending"] {
            if let Some(value) = value
                .get(name)
                .filter(|value| value.is_boolean() || value.as_str().is_some_and(valid_status))
            {
                status.insert(name.to_owned(), value.clone());
            }
        }
        if !status.is_empty() {
            mutation.observed = Some(Value::Object(status));
        }
    }
}

fn valid_status(value: &str) -> bool {
    value.len() <= 64
        && value
            .bytes()
            .all(|b| b.is_ascii_alphanumeric() || matches!(b, b'_' | b'-'))
}

pub(crate) fn interruption() -> Result<u8, Failure> {
    let state = state();
    let mutation = state.mutation.as_ref();
    let status = mutation
        .and_then(|mutation| mutation.observed.as_ref())
        .and_then(|observed| observed["state"].as_str());
    Err(match mutation {
        None => Failure::new(7, "local read-only wait interrupted"),
        Some(_)
            if matches!(
                status,
                Some(
                    "accepted"
                        | "queued"
                        | "dispatched"
                        | "running"
                        | "still_running"
                        | "applied"
                        | "pending"
                        | "admitted"
                )
            ) =>
        {
            Failure::new(6, "local wait interrupted; admitted work continues")
        }
        Some(_) if status == Some("failed") => Failure::new(1, "awaited work failed"),
        Some(_) if status == Some("succeeded") => return Ok(0),
        Some(_) if status == Some("rejected") => Failure::new(3, "awaited work was rejected"),
        Some(_) if matches!(status, Some("cancelled" | "interrupted")) => {
            Failure::new(7, "awaited work was interrupted")
        }
        Some(_) => Failure::new(4, "local wait interrupted; mutation outcome is unknown"),
    })
}

fn error_record(failure: &Failure, mutation: Option<&Mutation>) -> Value {
    let mut error = json!({
        "code": failure.code.as_deref().unwrap_or_else(|| Failure::default_code(failure.exit_code)),
        "message": failure.wire.as_ref().map_or(failure.message.as_str(), |wire| wire.message.as_str()),
    });
    if let Some(wire) = &failure.wire {
        for (name, value) in [
            ("details", json!(wire.details)),
            ("where", json!(wire.failure_where)),
            ("origin", json!(wire.origin)),
            ("origin_evidence", json!(wire.origin_evidence)),
            ("routing", json!(wire.routing)),
        ] {
            if !value.is_null() {
                error[name] = value;
            }
        }
    }
    let mut record =
        json!({"version":1, "type":"error", "exit_code":failure.exit_code, "error":error});
    if let Some(mutation) = mutation {
        record["id"] = json!(mutation.id);
        if let Some(observed) = &mutation.observed {
            record["observed_status"] = observed.clone();
        }
    }
    record
}

fn diagnostics(values: &[StderrDiagnostic]) -> io::Result<()> {
    let mut values = values.to_vec();
    let mut record = json!({
        "version":1, "type":"diagnostic", "level":"error", "message":"stderr diagnostics",
        "data": [],
    });
    let overhead = json_frame(&record, MAX_STDERR_DIAGNOSTIC_BYTES)?.len() - 2;
    bound_stderr_diagnostics(&mut values, MAX_STDERR_DIAGNOSTIC_BYTES - overhead);
    if renderer().json {
        record["data"] = json!(values);
        stderr(json_frame(&record, MAX_STDERR_DIAGNOSTIC_BYTES))
    } else {
        stderr(Ok(text_frame(
            &format!("stderr diagnostics: {}", json!(values)),
            true,
            false,
        )))
    }
}

fn report(failure: &Failure, mutation: Option<&Mutation>) -> io::Result<()> {
    if renderer().json {
        stderr(json_frame(
            &error_record(failure, mutation),
            MAX_RPC_FRAME_BYTES,
        ))?;
    } else {
        let mut frame = if renderer().stderr_color {
            b"\x1b[31merror:\x1b[0m ".to_vec()
        } else {
            b"error: ".to_vec()
        };
        frame.extend(text_frame(&failure.message, true, false));
        if let Some(mutation) = mutation {
            frame.extend(text_frame(&format!("id={}", mutation.id), true, false));
            if let Some(status) = &mutation.observed {
                frame.extend(text_frame(
                    &format!("observed status: {status}"),
                    true,
                    false,
                ));
            }
        }
        stderr(Ok(frame))?;
    }
    if !failure.diagnostics.is_empty() {
        diagnostics(&failure.diagnostics)?;
    }
    Ok(())
}

pub(crate) fn finish(result: Result<u8, Failure>) -> u8 {
    let (mutation, output_error) = {
        let mut state = state();
        (state.mutation.clone(), state.output_error.take())
    };
    if output_error
        .as_ref()
        .is_some_and(|error| error.error.kind() == io::ErrorKind::BrokenPipe)
    {
        return result.unwrap_or_else(|failure| failure.exit_code);
    }
    let exit = match result {
        Ok(exit) => {
            if renderer().json && (1..=7).contains(&exit) {
                let message = match exit {
                    1 => "operation failed or the requested result is missing",
                    2 => "invalid input",
                    3 => "request rejected before effect",
                    4 => "outcome is unknown or the response was invalid",
                    5 => "wait deadline elapsed",
                    6 => "operation is still pending",
                    7 => "wait or awaited operation was interrupted",
                    _ => unreachable!(),
                };
                let _ = report(&Failure::new(exit, message), mutation.as_ref());
            }
            exit
        }
        Err(failure) => {
            let _ = report(&failure, mutation.as_ref());
            failure.exit_code
        }
    };
    let Some(OutputError { stream, error }) = output_error else {
        return exit;
    };
    let exit = if mutation.is_none() || exit == 0 {
        1
    } else {
        exit
    };
    let _ = report(
        &Failure::new(exit, format!("cannot write or flush {stream}: {error}")),
        mutation.as_ref(),
    );
    exit
}

/// A watch waits for each write before reading its next page. The writer is
/// outside Tokio's blocking pool so a full pipe cannot hold up Ctrl-C exit.
pub(super) struct StreamWriter(tokio::sync::mpsc::Sender<StreamFrame>);

struct StreamFrame {
    bytes: Vec<u8>,
    result: tokio::sync::oneshot::Sender<io::Result<()>>,
}

impl StreamWriter {
    pub(super) fn new() -> io::Result<Self> {
        let (send, mut receive) = tokio::sync::mpsc::channel::<StreamFrame>(1);
        std::thread::Builder::new()
            .name("swarm-watch-output".into())
            .spawn(move || {
                while let Some(StreamFrame { bytes, result }) = receive.blocking_recv() {
                    let output = write_frame(io::stdout().lock(), &bytes);
                    let failed = output.is_err();
                    let _ = result.send(output);
                    if failed {
                        break;
                    }
                }
            })?;
        Ok(Self(send))
    }

    pub(super) async fn value(&self, value: &Value, machine: bool) -> io::Result<()> {
        let (send, receive) = tokio::sync::oneshot::channel();
        let bytes = value_frame(value, machine)?;
        self.0
            .send(StreamFrame {
                bytes,
                result: send,
            })
            .await
            .map_err(|_| io::Error::other("watch output worker exited"))?;
        receive
            .await
            .map_err(|_| io::Error::other("watch output worker exited"))?
    }
}
