//! Bind the selected Linux x64 executable to Google's current CLI release.
//!
//! Google publishes the archive URL and SHA-512 digest in its public updater
//! manifest. Verify that archive, then hash its `antigravity` payload. The
//! installed CLI's digest must match before Swarm records its qualification.

use eliot_core as core;
use eliot_core::api::RouteExecutableIdentity;
use flate2::read::GzDecoder;
use serde::Deserialize;
use sha2::{Digest, Sha256, Sha512};
use std::{
    future::Future,
    io::{Read, Seek, SeekFrom},
    path::Path,
    pin::Pin,
    time::{Duration, Instant},
};
use tokio::io::AsyncWriteExt;

const MANIFEST_URL: &str = "https://antigravity-cli-auto-updater-974169037036.us-central1.run.app/manifests/linux_amd64.json";
const RELEASE_PREFIX: &str = "https://storage.googleapis.com/antigravity-public/antigravity-cli/";
const MAX_MANIFEST_BYTES: usize = 16 * 1024;
const MAX_ARCHIVE_BYTES: u64 = 512 * 1024 * 1024;
const MAX_PAYLOAD_BYTES: u64 = 512 * 1024 * 1024;
const IDENTITY_REFUSAL: &str =
    "Antigravity Linux executable did not match Google's current verified release";

#[derive(Deserialize)]
struct ReleaseManifest {
    version: String,
    url: String,
    sha512: String,
}

pub(super) fn verify_latest_linux_cli(
    executable: RouteExecutableIdentity,
    deadline: Instant,
) -> Pin<Box<dyn Future<Output = core::Result<()>> + Send>> {
    Box::pin(async move {
        let verified = tokio::time::timeout_at(
            tokio::time::Instant::from_std(deadline),
            verify_latest_linux_cli_async(executable, deadline),
        )
        .await;
        verified
            .ok()
            .and_then(Result::ok)
            .ok_or_else(|| core::Error::new(core::ErrorCode::Unsupported, IDENTITY_REFUSAL))
    })
}

async fn verify_latest_linux_cli_async(
    executable: RouteExecutableIdentity,
    deadline: Instant,
) -> Result<(), ()> {
    let local_digest = executable.sha256.as_deref().ok_or(())?;
    if !core::is_lowercase_hex(local_digest, 64) {
        return Err(());
    }
    let remaining = deadline.checked_duration_since(Instant::now()).ok_or(())?;
    let client = reqwest::Client::builder()
        .redirect(reqwest::redirect::Policy::none())
        .connect_timeout(remaining.min(Duration::from_secs(10)))
        .timeout(remaining)
        .build()
        .map_err(|_| ())?;
    let manifest_response = client.get(MANIFEST_URL).send().await.map_err(|_| ())?;
    if !manifest_response.status().is_success()
        || manifest_response.url().as_str() != MANIFEST_URL
        || manifest_response
            .content_length()
            .is_some_and(|length| length > MAX_MANIFEST_BYTES as u64)
    {
        return Err(());
    }
    let manifest_bytes = read_bounded_response(manifest_response, MAX_MANIFEST_BYTES).await?;
    let manifest: ReleaseManifest = serde_json::from_slice(&manifest_bytes).map_err(|_| ())?;
    validate_official_archive_url(&manifest.version, &manifest.url)?;
    if !core::is_lowercase_hex(&manifest.sha512, 128) {
        return Err(());
    }
    let archive_response = client.get(&manifest.url).send().await.map_err(|_| ())?;
    if !archive_response.status().is_success()
        || archive_response.url().as_str() != manifest.url
        || archive_response
            .content_length()
            .is_some_and(|length| length > MAX_ARCHIVE_BYTES)
    {
        return Err(());
    }

    let mut archive = tokio::fs::File::from_std(tempfile::tempfile().map_err(|_| ())?);
    let mut response = archive_response;
    let mut downloaded = 0_u64;
    let mut archive_hash = Sha512::new();
    while let Some(chunk) = response.chunk().await.map_err(|_| ())? {
        if Instant::now() >= deadline {
            return Err(());
        }
        downloaded = downloaded
            .checked_add(chunk.len() as u64)
            .filter(|length| *length <= MAX_ARCHIVE_BYTES)
            .ok_or(())?;
        archive_hash.update(&chunk);
        archive.write_all(&chunk).await.map_err(|_| ())?;
    }
    if downloaded == 0
        || hex_lowercase(&archive_hash.finalize()) != manifest.sha512
        || Instant::now() >= deadline
    {
        return Err(());
    }
    archive.flush().await.map_err(|_| ())?;
    let archive = archive.into_std().await;
    let expected_digest = local_digest.to_owned();
    let payload_digest =
        tokio::task::spawn_blocking(move || verified_payload_digest(archive, deadline))
            .await
            .map_err(|_| ())??;
    if payload_digest != expected_digest || Instant::now() >= deadline {
        return Err(());
    }
    Ok(())
}

async fn read_bounded_response(
    mut response: reqwest::Response,
    limit: usize,
) -> Result<Vec<u8>, ()> {
    let mut bytes = Vec::with_capacity(response.content_length().unwrap_or(0) as usize);
    while let Some(chunk) = response.chunk().await.map_err(|_| ())? {
        if bytes.len().saturating_add(chunk.len()) > limit {
            return Err(());
        }
        bytes.extend_from_slice(&chunk);
    }
    Ok(bytes)
}

fn validate_official_archive_url(version: &str, url: &str) -> Result<(), ()> {
    let mut parts = version.split('.');
    let valid_version = (0..3).all(|_| {
        parts
            .next()
            .is_some_and(|part| !part.is_empty() && part.bytes().all(|byte| byte.is_ascii_digit()))
    }) && parts.next().is_none();
    if !valid_version {
        return Err(());
    }
    let release_path = url.strip_prefix(RELEASE_PREFIX).ok_or(())?;
    let (release_id, suffix) = release_path.split_once('/').ok_or(())?;
    let (release_version, build_id) = release_id.rsplit_once('-').ok_or(())?;
    if release_version != version
        || build_id.is_empty()
        || !build_id.bytes().all(|byte| byte.is_ascii_digit())
        || suffix != "linux-x64/cli_linux_x64.tar.gz"
        || url.bytes().any(|byte| byte.is_ascii_whitespace())
    {
        return Err(());
    }
    Ok(())
}

fn verified_payload_digest(mut archive: std::fs::File, deadline: Instant) -> Result<String, ()> {
    archive.seek(SeekFrom::Start(0)).map_err(|_| ())?;
    let mut tar = tar::Archive::new(GzDecoder::new(archive));
    let entries = tar.entries().map_err(|_| ())?;
    let mut payload_digest = None;
    for entry in entries {
        if Instant::now() >= deadline {
            return Err(());
        }
        let mut entry = entry.map_err(|_| ())?;
        let regular_file = entry.header().entry_type().is_file();
        let declared_size = entry.size();
        let name = entry.path().map_err(|_| ())?;
        if name != Path::new("antigravity")
            || !regular_file
            || declared_size == 0
            || declared_size > MAX_PAYLOAD_BYTES
            || payload_digest.is_some()
        {
            return Err(());
        }
        drop(name);
        let mut read = 0_u64;
        let mut hash = Sha256::new();
        let mut buffer = [0_u8; 64 * 1024];
        loop {
            if Instant::now() >= deadline {
                return Err(());
            }
            let count = entry.read(&mut buffer).map_err(|_| ())?;
            if count == 0 {
                break;
            }
            read = read
                .checked_add(count as u64)
                .filter(|length| *length <= MAX_PAYLOAD_BYTES)
                .ok_or(())?;
            hash.update(&buffer[..count]);
        }
        if read != declared_size {
            return Err(());
        }
        payload_digest = Some(hex_lowercase(&hash.finalize()));
    }
    let payload_digest = payload_digest.ok_or(())?;
    if Instant::now() >= deadline {
        return Err(());
    }
    Ok(payload_digest)
}

fn hex_lowercase(bytes: &[u8]) -> String {
    use std::fmt::Write as _;

    let mut output = String::with_capacity(bytes.len() * 2);
    for byte in bytes {
        let _ = write!(output, "{byte:02x}");
    }
    output
}
