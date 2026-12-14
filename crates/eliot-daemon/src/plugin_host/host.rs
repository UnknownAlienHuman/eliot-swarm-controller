mod active_turn_recovery;
mod actor;
mod dispatch;
mod environment;
mod instance_dir;
mod launch;
mod mcp_sources;
mod native_children;
mod native_queries;
mod native_reader;
mod process_exit;
mod protocol;
mod recovery;
mod restart;
mod runtime_call;
#[cfg(any(windows, target_os = "linux"))]
mod runtime_retirement;
mod source_gaps;
mod source_handoff;
mod source_intake;
mod source_reader;
mod startup;
mod state;
mod stop;
mod task_runtime;

pub(crate) use dispatch::{OWNER_INTERRUPT_TIMEOUT, PendingCommand};
pub(crate) use process_exit::forget_revoked_agent_token;
pub(crate) use source_intake::task_turn_capture;
pub(crate) use startup::StartError;
pub(crate) use state::{AgentCredentials, PluginHost, PluginHostOptions};
pub(crate) use task_runtime::{
    TaskAttemptRuntime, TaskRuntimeError, TaskRuntimeReceipt, TaskRuntimeState,
};

use actor::run_agent_inner;
use dispatch::*;
use environment::*;
use instance_dir::*;
use process_exit::*;
use protocol::*;
use recovery::*;
use runtime_call::{RuntimeEffect, read_runtime_start};
#[cfg(any(windows, target_os = "linux"))]
use runtime_retirement::RecordedStop;
use source_gaps::*;
use source_intake::serve_plugin_requests;
use source_reader::*;
use startup::*;
use state::*;
use stop::*;

use super::{PluginClient, PluginConnection};
use crate::bus::Bus;
use crate::command_guard::CommandGuardPolicy;
use crate::harness_capabilities::HarnessCapabilities;
use crate::monitor::Monitoring;
use crate::platform::custody::{AgentCustodies, AgentSpawnError, LocalPeer};
#[cfg(any(windows, target_os = "linux"))]
use crate::platform::runtime_protocol::Bootstrap;
#[cfg(target_os = "linux")]
use crate::platform::unix::runtime as runtime_platform;
#[cfg(windows)]
use crate::platform::windows::runtime as runtime_platform;
use crate::platform::{OwnedChild, minimal_plugin_environment};
use crate::redaction::SecretSet;
use crate::rpc_latency::StoreHandle;
use crate::{
    common::now_ms,
    config::{build_process_environment, insert_environment},
};
#[cfg(any(windows, target_os = "linux"))]
use eliot_core::AgentState;
use eliot_core::{
    Agent, BatchAck, Command, ContextItem, Error, ErrorCode, ExecutionScope, InjectPoint,
    ProcessExit, ProcessIdentity, Result, SecretPolicy, SourceBatch, SourceGap, SourceGapAck,
    StderrSource,
    api::{ArtifactKind, ArtifactView},
    is_start_verb,
};
use eliot_plugin::{
    AgentCommandParams, AgentCommandVerb, PluginManifest, StderrCapture, StderrView,
    protocol::{AgentModelsParams, ModelCatalogue},
    spawn_plugin_stderr,
    sync::LockExt,
};
use eliot_store::{AgentLossEvidence, OwnedExitProof};
use serde_json::{Map, Value, json};
use std::{
    collections::{HashMap, HashSet},
    future::Future,
    path::{Path, PathBuf},
    pin::Pin,
    process::Stdio,
    sync::{
        Arc, Mutex, Weak,
        atomic::{AtomicBool, AtomicU8, Ordering},
    },
    time::Duration,
};
#[expect(
    clippy::disallowed_types,
    reason = "The plugin host launches native adapter workers under owned process custody."
)]
use tokio::process::Command as ProcessCommand;
use tokio::{
    sync::{Mutex as AsyncMutex, Semaphore, mpsc, oneshot, watch},
    time::{Instant, sleep_until, timeout_at},
};
use ulid::Ulid;
