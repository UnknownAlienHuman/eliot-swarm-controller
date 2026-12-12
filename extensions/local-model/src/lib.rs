//! Endpoint operations for the Owner-run local model extension.
//! Network replies are never proof of process ownership.
pub mod config;
pub mod endpoint;
pub mod instance;
#[cfg(windows)]
pub mod lifecycle;
pub mod profile;
#[cfg(any(unix, windows))]
pub mod state;
