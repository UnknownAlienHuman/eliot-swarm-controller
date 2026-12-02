//! Composition binding for the native translator used by one-shot inference.

use eliot_core::ErrorCode;
use eliot_core::{Error, Result};
use std::{
    ffi::OsString,
    path::{Path, PathBuf},
    sync::OnceLock,
};

pub struct TextResult {
    pub text: String,
    pub session_id: String,
}

#[derive(Clone, Copy)]
pub struct TextInferenceAdapter {
    pub executable_key: &'static str,
    pub decode_route: fn(&[u8]) -> Option<PathBuf>,
    pub invalid_executable: &'static str,
    pub credentials_file: &'static str,
    pub arguments: fn() -> Vec<String>,
    pub environment: fn(&Path) -> Vec<(&'static str, OsString)>,
    pub result: fn(&[u8], usize) -> Result<TextResult>,
}

static ADAPTER: OnceLock<TextInferenceAdapter> = OnceLock::new();

pub fn register(adapter: TextInferenceAdapter) -> Result<()> {
    ADAPTER.set(adapter).map_err(|_| {
        Error::new(
            ErrorCode::Internal,
            "text inference adapter already registered",
        )
    })
}

pub fn configured() -> Result<TextInferenceAdapter> {
    ADAPTER.get().copied().ok_or_else(|| {
        Error::new(
            ErrorCode::Unsupported,
            "text inference adapter was not registered",
        )
    })
}
