//! Recover one exact input from bounded, newest-first native history.

mod files;
pub use files::{
    find_exact_history, history_failure_for_log, history_limit_exceeded, is_native_uuid,
    read_history_records,
};
