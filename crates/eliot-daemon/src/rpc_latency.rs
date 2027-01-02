//! In-memory RPC observations and request-local Store acquisition timing.
use crate::store_lock::StoreLock;
use eliot_core::api::{
    RPC_LATENCY_SAMPLES_PER_METHOD, RPC_LATENCY_SLOW_CALLS, RPC_LATENCY_WINDOW_SECONDS,
    RpcAdmissionPercentiles, RpcLatencyPercentiles, RpcLatencyReport, RpcMethodLatency,
    RpcStoreAdmissionLatency, RpcStoreWriterHold, SlowRpcCall,
};
use eliot_plugin::sync::LockExt;
use std::{
    cell::Cell,
    collections::{BTreeMap, VecDeque},
    future::Future,
    panic::Location,
    sync::Mutex,
    time::{Duration, Instant},
};

const WINDOW: Duration = Duration::from_secs(RPC_LATENCY_WINDOW_SECONDS);

tokio::task_local! {
    static STORE_TIMING: Cell<RequestTiming>;
}
#[derive(Clone, Copy, Default)]
pub(crate) struct RequestTiming {
    method: Option<&'static str>,
    ingress: Option<Instant>,
    pub(crate) wait: Duration,
    last_acquire: Duration,
    pub(crate) admission: Option<StoreAdmissionTiming>,
}

#[derive(Clone, Copy)]
pub(crate) struct StoreAdmissionTiming {
    writer_wait: Duration,
    admission_writer_wait: Duration,
    ingress_to_commit: Duration,
    sqlite_commit: Duration,
}

pub(crate) async fn measure_store_wait<F: Future>(
    method: Option<&'static str>,
    ingress: Option<Instant>,
    work: F,
) -> (F::Output, RequestTiming) {
    STORE_TIMING
        .scope(
            Cell::new(RequestTiming {
                method,
                ingress,
                ..RequestTiming::default()
            }),
            async {
                let result = work.await;
                (result, STORE_TIMING.with(Cell::get))
            },
        )
        .await
}

pub(crate) fn observes_admission() -> bool {
    STORE_TIMING
        .try_with(|timing| timing.get().ingress.is_some())
        .unwrap_or(false)
}

pub(crate) fn measure_admission<T>(work: impl FnOnce() -> T) -> T {
    if !observes_admission() {
        return work();
    }
    let (result, commit) = eliot_store::observe_commit(work);
    if let Some(commit) = commit {
        record_admission(commit, Duration::ZERO, last_acquire_wait());
    }
    result
}

/// Record one admission with both the cumulative request wait and the wait
/// for the single writer acquisition that precedes this COMMIT. Grouped
/// callers pass their worker boundary (queueing included); single
/// acquisitions use the most recent lock wait, since no other acquisition
/// can run between the committing guard and this call.
pub(crate) fn record_admission(
    (committed, sqlite_commit): (Instant, Duration),
    worker_wait: Duration,
    admission_writer_wait: Duration,
) {
    let _ = STORE_TIMING.try_with(|timing| {
        let mut sample = timing.get();
        if let Some(ingress) = sample.ingress {
            sample.admission = Some(StoreAdmissionTiming {
                writer_wait: sample.wait + worker_wait,
                admission_writer_wait,
                ingress_to_commit: committed.saturating_duration_since(ingress),
                sqlite_commit,
            });
            timing.set(sample);
        }
    });
}

fn last_acquire_wait() -> Duration {
    STORE_TIMING
        .try_with(|timing| timing.get().last_acquire)
        .unwrap_or_default()
}

pub(crate) fn current_method() -> Option<&'static str> {
    STORE_TIMING.try_with(|t| t.get().method).ok().flatten()
}

pub(crate) struct StoreWait(Instant);
impl StoreWait {
    pub(crate) fn start() -> Option<Self> {
        STORE_TIMING.try_with(|_| Self(Instant::now())).ok()
    }
}
impl Drop for StoreWait {
    fn drop(&mut self) {
        let _ = STORE_TIMING.try_with(|timing| {
            let mut sample = timing.get();
            let waited = self.0.elapsed();
            sample.wait += waited;
            sample.last_acquire = waited;
            timing.set(sample);
        });
    }
}

// Both dimensions are fixed by the binary. Never key on request data.
pub(crate) type WriterSite = (&'static str, &'static Location<'static>);

#[derive(Default)]
pub(crate) struct WriterHolds {
    duration: Histogram,
    total_us: u64,
}

impl StoreLock {
    pub(crate) fn record_hold(
        &self,
        method: &'static str,
        site: &'static Location<'static>,
        hold: Duration,
    ) {
        {
            let mut sites = self.holds.lock_recover();
            let sample = sites.entry((method, site)).or_default();
            sample.duration.record(hold);
            sample.total_us = sample.total_us.saturating_add(micros(hold));
        }
        if hold >= Duration::from_millis(10) {
            crate::logging::record_slow_writer(method, site, micros(hold));
        }
    }

    fn writer_holds(&self) -> Vec<RpcStoreWriterHold> {
        let mut report: Vec<_> = self
            .holds
            .lock_recover()
            .iter()
            .map(|(&(method, site), sample)| RpcStoreWriterHold {
                method: method.to_owned(),
                site: site.to_string(),
                hold_us: sample.duration.percentiles(),
                max_us: sample.duration.max_us,
                total_us: sample.total_us,
            })
            .collect();
        report.sort_by_key(|row| std::cmp::Reverse(row.max_us));
        report
    }

    pub(crate) fn log_writer_holds(
        &self,
        policy: &eliot_core::SecretPolicy,
        report: &RpcLatencyReport,
    ) {
        if self.log_holds {
            crate::logging::record_writer_holds(policy, &report.store_writer_holds);
        }
    }
}

#[derive(Clone, Copy)]
struct Sample {
    finished: Instant,
    duration_us: u64,
    store_wait_us: u64,
}

#[derive(Default)]
pub(crate) struct RpcLatencies {
    // The only keys are static names from the daemon's method manifest.
    methods: Mutex<BTreeMap<&'static str, VecDeque<Sample>>>,
    admissions: Mutex<BTreeMap<&'static str, AdmissionHistograms>>,
}

impl RpcLatencies {
    pub(crate) fn record_admission(
        &self,
        method: &'static str,
        sample: StoreAdmissionTiming,
        response_encode: Duration,
    ) {
        let mut admissions = self.admissions.lock_recover();
        let method = admissions.entry(method).or_default();
        method.writer_wait.record(sample.writer_wait);
        method
            .admission_writer_wait
            .record(sample.admission_writer_wait);
        method.ingress_to_commit.record(sample.ingress_to_commit);
        method.sqlite_commit.record(sample.sqlite_commit);
        method.response_encode.record(response_encode);
    }

    pub(crate) fn record(&self, method: &'static str, duration: Duration, store_wait: Duration) {
        let mut methods = self.methods.lock_recover();
        let sample = Sample {
            finished: Instant::now(),
            duration_us: micros(duration),
            store_wait_us: micros(store_wait),
        };
        let window = methods.entry(method).or_default();
        while window.front().is_some_and(|old| {
            sample.finished.saturating_duration_since(old.finished) > WINDOW
                || window.len() == RPC_LATENCY_SAMPLES_PER_METHOD
        }) {
            window.pop_front();
        }
        window.push_back(sample);
    }

    pub(crate) fn report(&self, store: &StoreLock) -> RpcLatencyReport {
        let now = Instant::now();
        // Release the shared lock before percentile calculation and ordering.
        let samples: Vec<_> = self
            .methods
            .lock_recover()
            .iter()
            .map(|(&method, window)| {
                (
                    method,
                    window
                        .iter()
                        .copied()
                        .filter(|sample| now.saturating_duration_since(sample.finished) <= WINDOW)
                        .collect::<Vec<_>>(),
                )
            })
            .filter(|(_, samples)| !samples.is_empty())
            .collect();
        let mut methods = Vec::with_capacity(samples.len());
        let mut slowest = Vec::new();
        for (method, samples) in samples {
            let mut duration: Vec<_> = samples.iter().map(|sample| sample.duration_us).collect();
            let mut wait: Vec<_> = samples.iter().map(|sample| sample.store_wait_us).collect();
            duration.sort_unstable();
            wait.sort_unstable();
            methods.push(RpcMethodLatency {
                method: method.to_owned(),
                count: samples.len(),
                duration_us: percentiles(&duration),
                store_wait_us: percentiles(&wait),
            });
            slowest.extend(
                duration
                    .into_iter()
                    .rev()
                    .take(RPC_LATENCY_SLOW_CALLS)
                    .map(|duration_us| (method, duration_us)),
            );
        }
        slowest.sort_unstable_by(|left, right| right.1.cmp(&left.1).then(left.0.cmp(right.0)));
        RpcLatencyReport {
            window_seconds: RPC_LATENCY_WINDOW_SECONDS,
            samples_per_method: RPC_LATENCY_SAMPLES_PER_METHOD,
            store_writer_holds: store.writer_holds(),
            methods,
            slowest: slowest
                .into_iter()
                .take(RPC_LATENCY_SLOW_CALLS)
                .map(|(method, duration_us)| SlowRpcCall {
                    method: method.to_owned(),
                    duration_us,
                })
                .collect(),
            store_admission: self
                .admissions
                .lock_recover()
                .iter()
                .map(|(&method, samples)| RpcStoreAdmissionLatency {
                    method: method.to_owned(),
                    writer_wait_us: samples.writer_wait.percentiles(),
                    admission_writer_wait_us: samples.admission_writer_wait.percentiles(),
                    ingress_to_commit_us: samples.ingress_to_commit.percentiles(),
                    sqlite_commit_us: samples.sqlite_commit.percentiles(),
                    response_encode_us: samples.response_encode.percentiles(),
                })
                .collect(),
        }
    }
}

fn percentiles(sorted: &[u64]) -> RpcLatencyPercentiles {
    let rank = |percent: usize| (percent * sorted.len()).div_ceil(100) - 1;
    RpcLatencyPercentiles {
        p50: sorted[rank(50)],
        p95: sorted[rank(95)],
        p99: Some(sorted[rank(99)]),
        max: sorted[sorted.len() - 1],
    }
}

#[derive(Default)]
struct AdmissionHistograms {
    writer_wait: Histogram,
    admission_writer_wait: Histogram,
    ingress_to_commit: Histogram,
    sqlite_commit: Histogram,
    response_encode: Histogram,
}

// Fixed 100µs buckets through 100ms and 5ms buckets through 10s. A percentile
// in the overflow bucket reports the observed maximum as its upper bound.
const FINE_BUCKETS: usize = 1000;
const COARSE_BUCKETS: usize = 1980;
const OVERFLOW: usize = FINE_BUCKETS + COARSE_BUCKETS + 1;

#[derive(Default)]
struct Histogram {
    count: u64,
    max_us: u64,
    // Grow only through the highest observed bucket, capped at OVERFLOW.
    // Most lock sites use only the first few buckets.
    buckets: Vec<u64>,
}

impl Histogram {
    fn record(&mut self, duration: Duration) {
        let us = micros(duration);
        let bucket = if us <= 100_000 {
            us.div_ceil(100) as usize
        } else if us <= 10_000_000 {
            FINE_BUCKETS + (us - 100_000).div_ceil(5_000) as usize
        } else {
            OVERFLOW
        };
        self.count += 1;
        self.max_us = self.max_us.max(us);
        if bucket >= self.buckets.len() {
            self.buckets.resize(bucket + 1, 0);
        }
        self.buckets[bucket] += 1;
    }

    fn percentiles(&self) -> RpcAdmissionPercentiles {
        let mut values = [0; 3];
        let mut ranks = [50, 95, 99]
            .map(|p| (self.count * p).div_ceil(100))
            .into_iter();
        let mut rank = ranks.next();
        let mut found = 0;
        let mut seen = 0;
        for (bucket, count) in self.buckets.iter().enumerate() {
            seen += count;
            while rank.is_some_and(|target| seen >= target) {
                values[found] = if bucket <= FINE_BUCKETS {
                    bucket as u64 * 100
                } else if bucket < OVERFLOW {
                    100_000 + (bucket - FINE_BUCKETS) as u64 * 5_000
                } else {
                    self.max_us
                }
                .min(self.max_us);
                found += 1;
                rank = ranks.next();
            }
            if rank.is_none() {
                break;
            }
        }
        let [p50, p95, p99] = values;
        RpcAdmissionPercentiles {
            count: self.count,
            p50,
            p95,
            p99,
        }
    }
}

fn micros(duration: Duration) -> u64 {
    duration.as_micros().try_into().unwrap_or(u64::MAX)
}
