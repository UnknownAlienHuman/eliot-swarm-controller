//! Bounded process-local measurements for the daemon's local RPC transport.
use schemars::JsonSchema;
use serde::{Deserialize, Serialize};

pub const RPC_LATENCY_WINDOW_SECONDS: u64 = 300;
pub const RPC_LATENCY_SAMPLES_PER_METHOD: usize = 128;
pub const RPC_LATENCY_SLOW_CALLS: usize = 10;

#[derive(JsonSchema, Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
pub struct RpcLatencyReport {
    pub window_seconds: u64,
    pub samples_per_method: usize,
    pub methods: Vec<RpcMethodLatency>,
    pub slowest: Vec<SlowRpcCall>,
    /// All Store admissions timed through local RPC diagnostics since daemon start.
    #[serde(default, skip_serializing_if = "Vec::is_empty")]
    pub store_admission: Vec<RpcStoreAdmissionLatency>,
    /// One sample per writer acquisition since startup, grouped by registered
    /// RPC method (or background worker) and static lock site.
    #[serde(default, skip_serializing_if = "Vec::is_empty")]
    pub store_writer_holds: Vec<RpcStoreWriterHold>,
}

#[derive(JsonSchema, Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
pub struct RpcStoreWriterHold {
    pub method: String,
    pub site: String,
    pub hold_us: RpcAdmissionPercentiles,
    pub max_us: u64,
    pub total_us: u64,
}

#[derive(JsonSchema, Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
pub struct RpcStoreAdmissionLatency {
    pub method: String,
    pub writer_wait_us: RpcAdmissionPercentiles,
    /// Wait for the single writer acquisition that precedes the measured
    /// COMMIT (for grouped writes, the group worker boundary). Unlike
    /// `writer_wait_us`, this excludes earlier reads in the same request.
    pub admission_writer_wait_us: RpcAdmissionPercentiles,
    pub ingress_to_commit_us: RpcAdmissionPercentiles,
    pub sqlite_commit_us: RpcAdmissionPercentiles,
    pub response_encode_us: RpcAdmissionPercentiles,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub ingress_to_owner_ack_us: Option<RpcAdmissionPercentiles>,
}

/// Percentiles from every observed sample. Values are upper bucket bounds.
#[derive(JsonSchema, Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
pub struct RpcAdmissionPercentiles {
    pub count: u64,
    pub p50: u64,
    pub p95: u64,
    pub p99: u64,
}

#[derive(JsonSchema, Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
pub struct RpcMethodLatency {
    pub method: String,
    pub count: usize,
    pub duration_us: RpcLatencyPercentiles,
    pub store_wait_us: RpcLatencyPercentiles,
}

#[derive(JsonSchema, Clone, Copy, Debug, PartialEq, Eq, Serialize, Deserialize)]
pub struct RpcLatencyPercentiles {
    pub p50: u64,
    pub p95: u64,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub p99: Option<u64>,
    pub max: u64,
}

#[derive(JsonSchema, Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
pub struct SlowRpcCall {
    pub method: String,
    pub duration_us: u64,
}
