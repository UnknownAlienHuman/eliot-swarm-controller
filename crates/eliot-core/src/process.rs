//! Process identity and sampling records.

use serde::{Deserialize, Serialize};

#[derive(schemars::JsonSchema, Clone, Debug, Serialize, Deserialize)]
pub struct ProcessIdentity {
    pub host_boot_id: String,
    pub pid: u32,
    pub start_time: u64,
}

impl PartialEq for ProcessIdentity {
    fn eq(&self, other: &Self) -> bool {
        self.key() == other.key()
    }
}

impl Eq for ProcessIdentity {}

impl PartialOrd for ProcessIdentity {
    fn partial_cmp(&self, other: &Self) -> Option<std::cmp::Ordering> {
        Some(self.cmp(other))
    }
}

impl Ord for ProcessIdentity {
    fn cmp(&self, other: &Self) -> std::cmp::Ordering {
        self.key().cmp(&other.key())
    }
}

impl std::hash::Hash for ProcessIdentity {
    fn hash<H: std::hash::Hasher>(&self, state: &mut H) {
        std::hash::Hash::hash(&self.key(), state);
    }
}

impl ProcessIdentity {
    /// Canonical identity key for this target. Windows FILETIME is an absolute
    /// creation timestamp, so its persisted boot estimate is metadata only.
    pub fn key(&self) -> (&str, u32, u64) {
        #[cfg(windows)]
        let boot = "";
        #[cfg(not(windows))]
        let boot = self.host_boot_id.as_str();
        (boot, self.pid, self.start_time)
    }
}

#[derive(schemars::JsonSchema, Clone, Copy, Debug, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum ProcessState {
    Running,
    Exited,
    Unknown,
}

#[derive(schemars::JsonSchema, Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
pub struct ProcessRecord {
    pub identity: ProcessIdentity,
    pub owner: String,
    pub role: String,
    pub state: ProcessState,
    pub exit_code: Option<i32>,
    pub updated_at: i64,
}

/// Ephemeral OS counters; absent values remain unknown and are not model progress.
#[derive(schemars::JsonSchema, Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
pub struct ProcessSample {
    pub record: ProcessRecord,
    pub cpu_time_ns: Option<u64>,
    pub rss_bytes: Option<u64>,
}

#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
pub struct ProcessSnapshot {
    pub samples: Vec<ProcessSample>,
    pub complete: bool,
}
