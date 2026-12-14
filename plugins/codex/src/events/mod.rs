mod children;
mod compaction;
mod handle;
mod native;
mod notifications;
mod processor;
mod server_requests;
mod task_child_usage;
mod task_facts;
mod turns;
mod usage;
mod warnings;

pub(crate) use handle::{
    AgentDeadlineActivity, CompactionProgress, EventConfig, EventHandle, EventStatus, TurnFacts,
    spawn,
};
pub(crate) use native::{attach_native_error, failed_turn_origin};
pub(crate) use task_child_usage::{TaskChildFrame, TaskChildUsageTracker, is_structural_frame};
pub(crate) use task_facts::*;
pub(crate) use usage::{TurnUsageSnapshots, observe_turn_usage, read_child_turn_model};

use self::children::{
    ChildReadback, ChildState, ChildThreads, UnavailableChild, spawned_item_id,
    spawned_parent_thread, top_level_parent_thread,
};
use crate::native_child::{
    ChildBinding, binding_from_ack, build_registration, is_admission_rejection, register_child,
};
use eliot_core::ErrorCode;
use eliot_core::{
    ChildRegistration, ContextItem, ContextWindowTracker, Error, NATIVE_WARNING_EVENT,
    PendingRequest, ProviderRestriction, Result, SecretPolicy, SessionTokenTotals, SessionUsage,
    TurnUsage,
    api::{NativeNotice, NativeNoticeKind},
    limits::{MAX_TOOL_COMMAND_BYTES, MAX_TOOL_ERROR_TAIL_BYTES},
    turn_started_data,
};
use eliot_plugin::{
    CommitSink, MAX_EVENT_BYTES, PeerClient,
    event_actor::{EventActor, StopDrain, StopRequest},
    event_buffer::{BufferedRpcFrame as BufferedNativeFrame, EarlyEventBuffer},
    native_data::{UNCLASSIFIED_NATIVE_EVENT, UnclassifiedDeduper, unclassified},
    native_transport::NativeFrameReceiver,
    protocol::MAX_COMMAND_ID_BYTES,
    session::{
        EVENT_DEADLINE, MessageCommit, StreamSource, attach_final_text,
        attach_native_error as shared_attach_native_error, attach_provider_restriction,
        event_id as shared_event_id, native_no_write, next_input_outcomes, rejected_control,
        request_reply_applied, request_settlement_event, unknown_control,
    },
    usage::{FirstCallUsage, call_input_tokens},
};
use futures_util::future::BoxFuture;
use handle::Control;
use native::{
    NativeItemStarted, command_text, event_id, failed_output_tail, has_non_user_items,
    is_advisory_notification, is_tool_type, known_notification, native_error_notice_kind,
    native_message_phase, native_notice_data, raw_turn_status, simple_git_switch_branch,
    terminal_provider_restriction, tool_item, turn_activity_notification, turn_outcome,
    turn_status, unclassified_native_item, validate_thread_and_turn,
};
use processor::{EventProcessor, RestartReadback, run};
use serde::{Deserialize, Serialize};
use serde_json::{Value, json};
use server_requests::{PendingNativeRequest, transport_key};
use std::collections::{BTreeMap, BTreeSet, HashMap, HashSet, VecDeque};
use tokio::{
    sync::{mpsc, oneshot, watch},
    task::{JoinError, JoinSet},
    time::Instant,
};
use usage::{late_turn_report, session_usage_from_token_usage};

use crate::native::{
    NativeClient, NativeFrame, StreamState,
    requests::{self},
    types::{
        NativeCommandExecutionItem, NativeErrorNotification, NativeFileChangeItem,
        NativeItemCompletedNotification, NativePatchChangeKind,
        NativeServerRequestResolvedNotification, NativeThreadItem, NativeThreadTokenUsage,
        NativeThreadTokenUsageUpdatedNotification, NativeTokenUsageDelta,
        NativeTurnCompletedNotification, NativeTurnError, NativeTurnStartedNotification,
        NativeTurnStatus,
    },
};
