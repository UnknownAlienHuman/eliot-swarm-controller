//! Recover one exact input from bounded, newest-first native history.

mod files;
pub use files::{find_exact_history, is_native_uuid, read_history_records};
