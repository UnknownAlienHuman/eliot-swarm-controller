mod children;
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

pub(crate) use handle::{EventConfig, EventHandle, EventStatus, spawn};
pub(crate) use native::{attach_native_error, failed_turn_origin};
pub(crate) use task_child_usage::TaskChildUsageTracker;
pub(crate) use task_facts::*;
pub(crate) use usage::{TurnUsageSnapshots, observe_turn_usage};

use children::ChildState;
use eliot_core::ErrorCode;
use eliot_core::{
    ContextWindowTracker, Error, NATIVE_WARNING_EVENT, PendingRequest, ProviderRestriction, Result,
    SecretPolicy, SessionTokenTotals, SessionUsage, TurnUsage,
    api::{NativeNotice, NativeNoticeKind},
    limits::{MAX_TOOL_COMMAND_BYTES, MAX_TOOL_ERROR_TAIL_BYTES},
};
use eliot_plugin::native_child::register_child;
use eliot_plugin::{
    CommitSink, MAX_EVENT_BYTES, PeerClient,
    native_data::{UNCLASSIFIED_NATIVE_EVENT, UnclassifiedDeduper, unclassified},
    native_transport::NativeFrameReceiver,
    session::{
        EVENT_DEADLINE, MessageCommit, StreamSource, attach_final_text,
        attach_native_error as shared_attach_native_error, attach_provider_restriction,
        event_id as shared_event_id, rejected_control, request_reply_applied,
        request_settlement_event,
    },
    usage::{FirstCallUsage, call_input_tokens},
};
use futures_util::future::BoxFuture;
use native::{
    command_text, event_id, failed_output_tail, has_non_user_items, is_advisory_notification,
    is_tool_type, native_error_notice_kind, native_message_phase, native_notice_data,
    raw_turn_status, simple_git_switch_branch, turn_activity_notification, turn_outcome,
    turn_status, unclassified_native_item, validate_thread_and_turn,
};
use processor::EventProcessor;
use serde_json::{Value, json};
use server_requests::PendingNativeRequest;
use std::collections::{BTreeMap, HashMap};
use tokio::{sync::watch, time::Instant};
use usage::{late_turn_report, session_usage_from_token_usage};

use crate::native::{
    NativeClient, NativeFrame, StreamState,
    requests::{self},
    types::{
        NativeErrorNotification, NativeThreadTokenUsage, NativeThreadTokenUsageUpdatedNotification,
        NativeTokenUsageDelta, NativeTurnCompletedNotification, NativeTurnError, NativeTurnStatus,
    },
};
