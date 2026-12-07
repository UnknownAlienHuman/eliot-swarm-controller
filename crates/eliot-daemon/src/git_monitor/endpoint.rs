//! Approved Git endpoint validation and protocol selection.

use super::{canonical_root, reject_links};
use eliot_core::{Error, ErrorCode, Result};
use std::path::Path;

pub(crate) fn validate_approved_endpoint(endpoint: &str) -> Result<()> {
    if Path::new(endpoint).is_absolute() {
        if endpoint.chars().any(char::is_control) || endpoint.contains("::") {
            return Err(Error::new(
                ErrorCode::Invalid,
                "absolute local Git endpoint contains an unsupported delimiter",
            ));
        }
        return Ok(());
    }
    endpoint_protocol(endpoint).map(|_| ())
}

pub(crate) fn endpoint_protocol(endpoint: &str) -> Result<&'static str> {
    let path = Path::new(endpoint);
    if path.is_absolute() {
        reject_links(path)?;
        let canonical = canonical_root(endpoint)?;
        if !canonical.is_dir() {
            return Err(Error::new(
                ErrorCode::Invalid,
                "absolute local Git endpoint must be an existing repository directory",
            ));
        }
        return Ok("file");
    }
    let url = reqwest::Url::parse(endpoint).map_err(|_| {
        Error::new(
            ErrorCode::Invalid,
            "git.fetch endpoint is not a supported URL",
        )
    })?;
    if url.username() != ""
        || url.password().is_some()
        || url.query().is_some()
        || url.fragment().is_some()
        || url.as_str() != endpoint
    {
        return Err(Error::new(
            ErrorCode::Invalid,
            "git.fetch endpoint must be a canonical direct URL without credentials or query data",
        ));
    }
    match url.scheme() {
        "https" if url.host_str().is_some() => Ok("https"),
        "http" if url.host_str().is_some() => Ok("http"),
        "git" if url.host_str().is_some() => Ok("git"),
        "file"
            if url
                .host_str()
                .is_none_or(|host| host.is_empty() || host == "localhost") =>
        {
            Ok("file")
        }
        _ => Err(Error::new(
            ErrorCode::Unsupported,
            "git.fetch supports only approved HTTPS and local file endpoints",
        )),
    }
}
