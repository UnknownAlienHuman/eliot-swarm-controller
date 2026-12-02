#![allow(
    unsafe_code,
    reason = "Read procfs identity and numeric process-independent sysconf values."
)]
use eliot_core::ErrorCode;
use eliot_core::{Error, ProcessState, Result};
use std::fs;

/// Process identity and counters read from /proc.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub struct LinuxProcessStat {
    pub parent: u32,
    pub pgid: i32,
    pub start_ticks: u64,
    pub state: ProcessState,
    pub cpu_time_ns: Option<u64>,
    pub rss_bytes: Option<u64>,
}

pub fn recorded_process_alive(pid: u32, start_ticks: u64) -> Result<bool> {
    match read_linux_process_stat(pid) {
        Ok(stat) => Ok(stat.start_ticks == start_ticks && stat.state != ProcessState::Exited),
        Err(error)
            if error.kind() == std::io::ErrorKind::NotFound
                || error.raw_os_error() == Some(libc::ESRCH) =>
        {
            Ok(false)
        }
        Err(error) => Err(Error::new(
            ErrorCode::ProcessCustodyUnknown,
            format!("read recorded process identity: {error}; no signal was sent"),
        )),
    }
}

pub fn read_linux_process_stat(pid: u32) -> std::io::Result<LinuxProcessStat> {
    if pid == 0 {
        return Err(std::io::Error::new(
            std::io::ErrorKind::InvalidInput,
            "PID must be positive",
        ));
    }
    // The record is read as bytes: a comm truncated mid-character is not
    // valid UTF-8, but only the ASCII fields around it are ever decoded.
    let stat = fs::read(format!("/proc/{pid}/stat"))?;
    parse_linux_process_stat_bytes(pid, &stat)
}

pub fn parse_linux_process_stat_bytes(pid: u32, stat: &[u8]) -> std::io::Result<LinuxProcessStat> {
    use std::io::{Error as IoError, ErrorKind};

    // The comm field may hold any bytes (spaces, parentheses, truncated
    // multibyte characters), so the PID is the ASCII run before the first
    // '(' and the fixed fields follow the last ')'.
    let open = stat
        .iter()
        .position(|byte| *byte == b'(')
        .ok_or_else(|| IoError::new(ErrorKind::InvalidData, "malformed process stat"))?;
    let close = stat
        .iter()
        .rposition(|byte| *byte == b')')
        .filter(|close| *close > open)
        .ok_or_else(|| IoError::new(ErrorKind::InvalidData, "malformed process stat"))?;
    let reported_pid = std::str::from_utf8(&stat[..open])
        .ok()
        .and_then(|pid| pid.trim().parse::<u32>().ok())
        .ok_or_else(|| IoError::new(ErrorKind::InvalidData, "malformed process PID"))?;
    if reported_pid != pid {
        return Err(IoError::new(
            ErrorKind::InvalidData,
            "process stat PID did not match requested PID",
        ));
    }
    // Fields after the final ')' start at field 3: pgrp is field 5 (index 2)
    // and starttime is field 22 (index 19). The comm field may contain spaces.
    let fields: Vec<_> = stat[close + 1..]
        .split(|byte| byte.is_ascii_whitespace())
        .filter(|field| !field.is_empty())
        .collect();
    let field = |index: usize| {
        fields
            .get(index)
            .and_then(|value| std::str::from_utf8(value).ok())
    };
    let pgid = field(2)
        .and_then(|value| value.parse::<i32>().ok())
        // Generic procfs census includes tasks without a process group, which
        // Linux represents as PGID 0. Owned group capture applies its own
        // positive, birth-checked leader validation.
        .filter(|value| *value >= 0)
        .ok_or_else(|| IoError::new(ErrorKind::InvalidData, "invalid process PGID"))?;
    let parent = field(1)
        .and_then(|value| value.parse::<u32>().ok())
        .ok_or_else(|| IoError::new(ErrorKind::InvalidData, "invalid process parent PID"))?;
    let start_ticks = field(19)
        .and_then(|value| value.parse::<u64>().ok())
        .ok_or_else(|| IoError::new(ErrorKind::InvalidData, "invalid process start time"))?;
    let state = match field(0) {
        Some("Z" | "X" | "x") => ProcessState::Exited,
        Some(_) => ProcessState::Running,
        None => {
            return Err(IoError::new(
                ErrorKind::InvalidData,
                "missing process state",
            ));
        }
    };
    // SAFETY: sysconf only reads the two process-independent numeric limits.
    let ticks_per_second = u64::try_from(unsafe { libc::sysconf(libc::_SC_CLK_TCK) })
        .ok()
        .filter(|n| *n > 0);
    let page_size = u64::try_from(unsafe { libc::sysconf(libc::_SC_PAGESIZE) })
        .ok()
        .filter(|size| *size > 0);
    let cpu_time_ns = field(11)
        .and_then(|v| v.parse::<u64>().ok())
        .zip(field(12).and_then(|v| v.parse::<u64>().ok()))
        .and_then(|(user, system)| user.checked_add(system))
        .zip(ticks_per_second)
        .and_then(|(ticks, frequency)| {
            u64::try_from(u128::from(ticks) * 1_000_000_000 / u128::from(frequency)).ok()
        });
    let rss_bytes = field(21)
        .and_then(|v| v.parse::<u64>().ok())
        .zip(page_size)
        .and_then(|(pages, size)| pages.checked_mul(size));
    Ok(LinuxProcessStat {
        parent,
        pgid,
        start_ticks,
        state,
        cpu_time_ns,
        rss_bytes,
    })
}
