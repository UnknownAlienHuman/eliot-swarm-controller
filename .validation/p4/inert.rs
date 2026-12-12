#![cfg_attr(windows, windows_subsystem = "windows")]
use serde_json::{Value, json};
use std::{
    env, fs::File,
    io::{self, Read, Write},
    net::{Ipv4Addr, TcpListener, TcpStream},
    path::PathBuf,
    thread,
    time::{Duration, Instant},
};
fn invalid(message: &'static str) -> io::Error {
    io::Error::new(io::ErrorKind::InvalidInput, message)
}
fn respond(mut stream: TcpStream, body: &[u8], expires: Instant) -> io::Result<()> {
    stream.set_nonblocking(false)?;
    let deadline = expires.min(Instant::now() + Duration::from_millis(300));
    let mut request = [0; 8192];
    let mut used = 0;
    while !request[..used].windows(4).any(|part| part == b"\r\n\r\n") {
        let budget = deadline.saturating_duration_since(Instant::now());
        if budget.is_zero() || used == request.len() { return Ok(()); }
        stream.set_read_timeout(Some(budget))?;
        match stream.read(&mut request[used..])? {
            0 => return Ok(()),
            count => used += count,
        }
    }
    let line = request[..used].split(|byte| *byte == b'\n').next().unwrap_or_default();
    let (status, body): (&str, &[u8]) = match line {
        b"GET /health HTTP/1.1\r" | b"GET /v1/status HTTP/1.1\r"
        | b"GET /health HTTP/1.0\r" | b"GET /v1/status HTTP/1.0\r" => ("200 OK", body),
        _ => ("404 Not Found", b"{}"),
    };
    let budget = deadline.saturating_duration_since(Instant::now());
    if budget.is_zero() { return Ok(()); }
    stream.set_write_timeout(Some(budget))?;
    write!(stream, "HTTP/1.1 {status}\r\nContent-Type: application/json\r\nContent-Length: {}\r\nConnection: close\r\n\r\n", body.len())?;
    stream.write_all(body)
}
fn main() -> io::Result<()> {
    let mut args = env::args_os().skip(1);
    if args.next().as_deref() != Some(std::ffi::OsStr::new("serve")) || args.next().as_deref() != Some(std::ffi::OsStr::new("--config")) {
        return Err(invalid("fixture requires serve --config ABSOLUTE_PATH"));
    }
    let config = PathBuf::from(args.next().ok_or_else(|| invalid("missing fixture config"))?);
    if args.next().is_some() || !config.is_absolute() || !config.is_file() {
        return Err(invalid("expected one absolute regular fixture config path"));
    }
    let mut bytes = Vec::new();
    File::open(config)?.take(8193).read_to_end(&mut bytes)?;
    if bytes.len() > 8192 { return Err(invalid("fixture config exceeds its bound")); }
    let config: Value = serde_json::from_slice(&bytes).map_err(io::Error::other)?;
    let nonce = config["fixture_nonce"].as_str()
        .filter(|value| value.len() == 32 && value.bytes().all(|b| b.is_ascii_hexdigit()))
        .ok_or_else(|| invalid("missing exact 32-hex fixture nonce"))?;
    let alias = config.pointer("/models/0/alias").and_then(Value::as_str)
        .filter(|value| value.starts_with("inert-") && value.len() <= 64
            && value.bytes().all(|b| b.is_ascii_alphanumeric() || b == b'-'))
        .ok_or_else(|| invalid("fixture model alias must begin inert-"))?;
    let port = config.pointer("/server/port").and_then(Value::as_u64)
        .and_then(|value| u16::try_from(value).ok()).filter(|value| *value >= 1024)
        .ok_or_else(|| invalid("fixture needs a nonprivileged explicit port"))?;
    if config.pointer("/server/host").and_then(Value::as_str) != Some("127.0.0.1") {
        return Err(invalid("fixture accepts IPv4 loopback only"));
    }
    let ttl = config["fixture_lifetime_s"].as_u64().unwrap_or(90);
    if !(1..=120).contains(&ttl) { return Err(invalid("fixture lifetime must be 1 to 120 seconds")); }
    let expires = Instant::now() + Duration::from_secs(ttl);
    let listener = TcpListener::bind((Ipv4Addr::LOCALHOST, port))?;
    listener.set_nonblocking(true)?;
    let pid = std::process::id();
    let payload = serde_json::to_vec(&json!({
        "status":"ok", "loaded":true, "loading":false, "model":alias,
        "fixture_nonce":nonce, "fixture_pid":pid, "fixture_port":port,
    })).map_err(io::Error::other)?;
    writeln!(io::stdout().lock(), "P4-FIXTURE READY {nonce} {pid} {port}")?;
    io::stdout().flush()?;
    while Instant::now() < expires {
        match listener.accept() {
            Ok((stream, peer)) if peer.ip().is_loopback() => { let _ = respond(stream, &payload, expires); }
            Ok(_) => {}
            Err(error) if error.kind() == io::ErrorKind::WouldBlock => thread::sleep(Duration::from_millis(20)),
            Err(error) if error.kind() == io::ErrorKind::Interrupted => {}
            Err(error) => return Err(error),
        }
    }
    Ok(())
}
