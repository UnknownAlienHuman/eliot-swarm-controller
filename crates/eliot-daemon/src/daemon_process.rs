//! Shared bounded I/O capture, process progress and family quiescence.

use crate::platform::CustodyObserver;
#[cfg(any(windows, target_os = "linux"))]
use crate::platform::OwnedChild;
use std::{
    io,
    sync::{
        Arc,
        atomic::{AtomicU64, Ordering},
    },
    time::Duration,
};
use tokio::io::{AsyncRead, AsyncReadExt};

pub(crate) struct BoundedCapture {
    pub(crate) bytes: Vec<u8>,
    pub(crate) exceeded: bool,
}

pub(crate) async fn capture_bounded<R: AsyncRead + Unpin>(
    reader: R,
    limit: usize,
    initial_capacity: usize,
) -> io::Result<BoundedCapture> {
    let mut bytes = Vec::with_capacity(limit.min(initial_capacity));
    reader
        .take(limit.saturating_add(1) as u64)
        .read_to_end(&mut bytes)
        .await?;
    let exceeded = bytes.len() > limit;
    bytes.truncate(limit);
    Ok(BoundedCapture { bytes, exceeded })
}

#[cfg(any(windows, target_os = "linux"))]
pub(crate) async fn wait_family_empty(
    child: &mut OwnedChild,
    timeout: std::time::Duration,
) -> eliot_core::Result<bool> {
    #[cfg(windows)]
    {
        child.wait_family_empty(timeout).await
    }
    #[cfg(target_os = "linux")]
    {
        child.wait_group_empty_except_leader(timeout).await
    }
}

/// One stall report for a supervised process: quiet time with no CPU/IO or
/// output growth. The process keeps running; the caller reports once.
#[derive(Clone, Debug)]
#[cfg_attr(windows, derive(serde::Serialize, serde::Deserialize))]
pub(crate) struct CheckStallEvidence {
    pub(crate) quiet_ms: u64,
    pub(crate) cpu_time_ns: u64,
    pub(crate) read_bytes: u64,
    pub(crate) written_bytes: u64,
    pub(crate) output_bytes: u64,
}

/// Count bytes at read time, before truncation or redaction, without retaining content.
pub(crate) struct ProgressReader<R>(pub(crate) R, pub(crate) Option<Arc<AtomicU64>>);

impl<R: AsyncRead + Unpin> AsyncRead for ProgressReader<R> {
    fn poll_read(
        mut self: std::pin::Pin<&mut Self>,
        cx: &mut std::task::Context<'_>,
        buf: &mut tokio::io::ReadBuf<'_>,
    ) -> std::task::Poll<io::Result<()>> {
        let before = buf.filled().len();
        let result = std::pin::Pin::new(&mut self.0).poll_read(cx, buf);
        if let Some(counter) = &self.1 {
            counter.fetch_add((buf.filled().len() - before) as u64, Ordering::Relaxed);
        }
        result
    }
}

/// Sample fresh custody counters. Missing observations break the evidence
/// interval. A stall is diagnostic only and never settles the process.
pub(crate) async fn watch_progress(
    observer: Option<CustodyObserver>,
    pid: Option<u32>,
    output: Option<Arc<AtomicU64>>,
    tx: Option<tokio::sync::mpsc::Sender<CheckStallEvidence>>,
) {
    use eliot_plugin::process_activity::{
        ProcessActivitySnapshot, StallDetector, StallObservation,
    };
    let Some(observer) = observer else {
        return std::future::pending().await;
    };
    const SAMPLE: Duration = Duration::from_secs(5);
    let mut detector = StallDetector::new(SAMPLE * 3);
    let mut tick = tokio::time::interval_at(tokio::time::Instant::now() + SAMPLE, SAMPLE);
    tick.set_missed_tick_behavior(tokio::time::MissedTickBehavior::Delay);
    loop {
        tick.tick().await;
        let sample = observer.clone();
        let activity = tokio::task::spawn_blocking(move || {
            sample.snapshot("process", crate::common::now_ms()).ok()?;
            Some(sample.activity_snapshot())
        })
        .await
        .ok()
        .flatten()
        .unwrap_or(ProcessActivitySnapshot::UNKNOWN);
        let output_bytes = output.as_ref().map_or(0, |n| n.load(Ordering::Relaxed));
        let now = std::time::Instant::now();
        if detector.observe(
            now,
            output_bytes,
            activity,
            eliot_core::limits::NATIVE_PROGRESS_WINDOW,
        ) != StallObservation::Stalled
        {
            continue;
        }
        let (Some(cpu_time_ns), Some(read_bytes), Some(written_bytes)) = (
            activity.cpu_time_ns,
            activity.read_bytes,
            activity.written_bytes,
        ) else {
            continue;
        };
        let quiet_ms = detector.observed_quiet_duration(now).as_millis() as u64;
        // Keep the sender alive until supervision ends. A closed receiver
        // would wake the check's select loop continuously after the notice.
        if let Some(tx) = &tx {
            let _ = tx.try_send(CheckStallEvidence {
                quiet_ms,
                cpu_time_ns,
                read_bytes,
                written_bytes,
                output_bytes,
            });
        } else {
            crate::logging::record_process_stall(&[
                ("pid", u64::from(pid.unwrap_or_default())),
                ("quiet_ms", quiet_ms),
                ("cpu_time_ns", cpu_time_ns),
                ("read_bytes", read_bytes),
                ("written_bytes", written_bytes),
                ("output_bytes", output_bytes),
            ]);
        }
        return std::future::pending().await;
    }
}
