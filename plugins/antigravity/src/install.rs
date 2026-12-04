//! Antigravity install discovery: the `agy` CLI serves both `acp`
//! (launch) and `models` (catalogue). The Electron app path is named only
//! for guidance and is never launched, executed or version-probed.

use eliot_core as core;
use eliot_core::ErrorCode;
use eliot_core::api::{RouteExecutableIdentity, TaskRouteCapability};
use eliot_plugin::install::{
    InstallDiscovery, InstallIdentity, InstallStrategy, cli_identity_matches, find_on_path,
    is_script_wrapper, linux_file_revision, local_roots,
};
use std::{
    future::Future,
    path::{Path, PathBuf},
    pin::Pin,
    process::Stdio,
    time::{Duration, Instant},
};
use tokio::io::{AsyncReadExt, AsyncWriteExt};

/// Public command for the native ACP/model CLI.
const CLI_STEM: &str = "agy";

pub(crate) fn matches_cli_name(cmd: &str) -> bool {
    cli_identity_matches(cmd, CLI_STEM)
        // Linux bundles may expose the original archive entry as the canonical path.
        || (cfg!(all(target_os = "linux", target_arch = "x86_64"))
            && Path::new(cmd).is_absolute()
            && Path::new(cmd).file_name().is_some_and(|name| name == "antigravity"))
}

/// Local-roots-relative IDE subpath, named for guidance only when no CLI is
/// found. The IDE is never returned, executed or version-probed.
pub const IDE_HINT_SUBPATH: &[&str] = &["Programs", "Antigravity", "Antigravity.exe"];

const ACP_PROBE_OUTPUT_LIMIT: usize = 64 * 1024;
const ACP_PROBE_ENVIRONMENT: &[&str] = &[
    "HOME",
    "LOCALAPPDATA",
    "APPDATA",
    "PATH",
    "SystemRoot",
    "TEMP",
    "TMP",
    "USERPROFILE",
    "WINDIR",
];

/// Negotiate the pinned Antigravity CLI's Task capabilities without creating
/// or loading a session. The probe never reads native credential stores.
pub fn task_route_capability_probe(
    executable: RouteExecutableIdentity,
    deadline: Instant,
) -> Pin<Box<dyn Future<Output = core::Result<Vec<TaskRouteCapability>>> + Send>> {
    Box::pin(async move { probe_task_route_capabilities(executable, deadline).await })
}

#[expect(
    clippy::disallowed_types,
    reason = "This bounded probe owns the selected Antigravity ACP child."
)]
async fn probe_task_route_capabilities(
    executable: RouteExecutableIdentity,
    deadline: Instant,
) -> core::Result<Vec<TaskRouteCapability>> {
    if Instant::now() >= deadline || !route_executable_matches(&executable) {
        return Err(task_route_probe_error());
    }

    let request = serde_json::to_vec(&serde_json::json!({
        "jsonrpc": "2.0",
        "id": 1,
        "method": "initialize",
        "params": {
            "protocolVersion": 1,
            "clientCapabilities": {
                "fs": {"readTextFile": false, "writeTextFile": false},
                "terminal": false,
                "auth": {"terminal": false}
            },
            "clientInfo": {"name": "eliot-route-doctor", "version": env!("CARGO_PKG_VERSION")}
        }
    }))
    .map_err(|_| task_route_probe_error())?;

    #[expect(
        clippy::disallowed_methods,
        reason = "This statement starts the owned Antigravity capability probe."
    )]
    let mut command = tokio::process::Command::new(&executable.path);
    command
        .arg("acp")
        .current_dir(std::env::temp_dir())
        .env_clear()
        .envs(
            ACP_PROBE_ENVIRONMENT
                .iter()
                .filter_map(|name| std::env::var_os(name).map(|value| (*name, value))),
        )
        .stdin(Stdio::piped())
        .stdout(Stdio::piped())
        .stderr(Stdio::piped())
        .kill_on_drop(true);
    let mut child = command.spawn().map_err(|_| task_route_probe_error())?;
    let stdin = child.stdin.take().ok_or_else(task_route_probe_error)?;
    let stdout = child.stdout.take().ok_or_else(task_route_probe_error)?;
    let stderr = child.stderr.take().ok_or_else(task_route_probe_error)?;
    let mut request = request;
    request.push(b'\n');

    let exchange = async {
        let write = async move {
            let mut stdin = stdin;
            stdin.write_all(&request).await
        };
        let read_stdout = async move {
            let mut limited = stdout.take((ACP_PROBE_OUTPUT_LIMIT + 1) as u64);
            let mut bytes = Vec::new();
            limited.read_to_end(&mut bytes).await.map(|_| bytes)
        };
        let read_stderr = async move {
            let mut limited = stderr.take((ACP_PROBE_OUTPUT_LIMIT + 1) as u64);
            let mut bytes = Vec::new();
            limited.read_to_end(&mut bytes).await.map(|_| bytes)
        };
        tokio::join!(write, read_stdout, read_stderr, child.wait())
    };
    let (write_result, stdout_result, stderr_result, status) =
        match tokio::time::timeout_at(tokio::time::Instant::from_std(deadline), exchange).await {
            Ok(result) => result,
            Err(_) => {
                kill_and_reap_probe(&mut child).await;
                return Err(task_route_probe_error());
            }
        };
    let stdout = stdout_result.map_err(|_| task_route_probe_error())?;
    let _stderr = stderr_result.map_err(|_| task_route_probe_error())?;
    if write_result.is_err()
        || stdout.len() > ACP_PROBE_OUTPUT_LIMIT
        || _stderr.len() > ACP_PROBE_OUTPUT_LIMIT
        || !status.map_err(|_| task_route_probe_error())?.success()
        || !route_executable_matches(&executable)
    {
        return Err(task_route_probe_error());
    }

    let initialize = stdout
        .split(|byte| *byte == b'\n')
        .filter_map(|line| serde_json::from_slice::<serde_json::Value>(line).ok())
        .find(|frame| frame.get("id") == Some(&serde_json::json!(1)))
        .and_then(|frame| frame.get("result").cloned())
        .and_then(|result| serde_json::from_value::<crate::native::InitializeResult>(result).ok())
        .ok_or_else(task_route_probe_error)?;
    if initialize.protocol_version != 1 {
        return Err(task_route_probe_error());
    }

    let mut capabilities = vec![
        TaskRouteCapability::StartWithExplicitEnvironment,
        TaskRouteCapability::StructuredTurnCompletion,
        TaskRouteCapability::Stop,
    ];
    if initialize.supports_load() {
        capabilities.extend([
            TaskRouteCapability::ReadSessionById,
            TaskRouteCapability::ResumeSessionById,
        ]);
    }
    Ok(capabilities)
}

async fn kill_and_reap_probe(child: &mut tokio::process::Child) {
    let _ = child.start_kill();
    let _ = tokio::time::timeout(Duration::from_secs(2), child.wait()).await;
}

fn route_executable_matches(executable: &RouteExecutableIdentity) -> bool {
    let path = Path::new(&executable.path);
    let Ok(metadata) = path.metadata() else {
        return false;
    };
    let Ok(modified) = metadata.modified() else {
        return false;
    };
    let Ok(modified) = modified.duration_since(std::time::UNIX_EPOCH) else {
        return false;
    };
    path.is_absolute()
        && metadata.is_file()
        && metadata.len() == executable.size
        && (modified.as_secs(), modified.subsec_nanos()) == executable.modified
        && linux_file_revision(&metadata) == executable.linux_file_revision
}

fn task_route_probe_error() -> core::Error {
    core::Error::new(
        ErrorCode::NativeReadback,
        "Antigravity ACP task capability negotiation could not be verified",
    )
}

/// The Antigravity install declaration read by shared install code.
pub fn discovery() -> InstallDiscovery {
    InstallDiscovery {
        name: "antigravity",
        model_hold_revision: None,
        exe_stems: &["agy"],
        strategy: InstallStrategy::FirstExisting,
        cli_identity: Some(matches_cli_name),
        version_identity: Some(InstallIdentity {
            matches_file: matches_cli_image,
            refusal: "executable did not establish Antigravity CLI identity and version",
        }),
        allow_script_wrapper: false,
        ide_hint_subpath: Some(IDE_HINT_SUBPATH),
        timeout_label: None,
        candidates: candidate_paths,
        searched: searched_locations,
        not_found: not_found_error,
        ide_missing: Some(ide_missing_error),
        ide_unsupported: Some(ide_unsupported_error),
        timeout_newer: None,
    }
}

#[cfg(all(target_os = "linux", target_arch = "x86_64"))]
fn matches_cli_image(program: &Path, deadline: Instant) -> bool {
    use sha2::{Digest, Sha256};
    use std::io::Read;

    // Exact `antigravity` payload from the SHA-512-verified Google Linux x64
    // 1.5.23-4790387785728000 archive pinned in docker/Dockerfile.
    const SIZE: u64 = 286_528_488;
    const SHA256: [u8; 32] = [
        0xdf, 0x8a, 0xbb, 0x2c, 0xbd, 0xec, 0x63, 0x53, 0x7f, 0xef, 0x6f, 0xf2, 0xdc, 0x4b, 0x9c,
        0xc5, 0x79, 0x1b, 0x5d, 0xe7, 0x36, 0x30, 0xdf, 0xcc, 0x0e, 0x6c, 0x83, 0x33, 0x9d, 0x18,
        0xd6, 0xc9,
    ];
    let Ok(file) = std::fs::File::open(program) else {
        return false;
    };
    if !file
        .metadata()
        .is_ok_and(|meta| meta.is_file() && meta.len() == SIZE)
    {
        return false;
    }
    let mut file = file.take(SIZE + 1);
    let mut buffer = [0; 64 * 1024];
    let mut hash = Sha256::new();
    while Instant::now() < deadline {
        match file.read(&mut buffer) {
            Ok(0) => {
                return Instant::now() < deadline && hash.finalize().as_slice() == SHA256;
            }
            Ok(read) => hash.update(&buffer[..read]),
            Err(_) => return false,
        }
    }
    false
}

#[cfg(not(all(target_os = "linux", target_arch = "x86_64")))]
fn matches_cli_image(program: &Path, deadline: Instant) -> bool {
    verify_cli_image(program, deadline).is_some()
}

/// Verify the installed console image without running it. Some Windows vendor
/// builds omit the Go module record, so authenticate the publisher there.
#[cfg(not(all(target_os = "linux", target_arch = "x86_64")))]
fn verify_cli_image(program: &Path, deadline: Instant) -> Option<()> {
    use object::{BinaryFormat, Object, ObjectSection, ReadRef, SectionFlags, read::ReadCache};
    let file = std::fs::File::open(program).ok()?;
    if file.metadata().ok()?.len() > 512 * 1024 * 1024 || Instant::now() >= deadline {
        return None;
    }
    let cache = ReadCache::new(&file);
    let image = object::File::parse(&cache).ok()?;
    #[cfg(windows)]
    if !is_windows_console(&image) {
        return None;
    }
    let section = match image.format() {
        BinaryFormat::Elf => image.section_by_name(".go.buildinfo"),
        BinaryFormat::MachO => image.section_by_name("__go_buildinfo"),
        // Go places its PE build info in the first initialized read/write section.
        BinaryFormat::Pe => image.sections().find(|section| {
            let expected = object::pe::IMAGE_SCN_CNT_INITIALIZED_DATA
                | object::pe::IMAGE_SCN_MEM_READ
                | object::pe::IMAGE_SCN_MEM_WRITE;
            matches!(section.flags(), SectionFlags::Coff { characteristics }
                if characteristics.without(object::pe::IMAGE_SCN_ALIGN_32BYTES) == expected)
                && section.address() != 0
                && section.size() != 0
        }),
        _ => None,
    }?;
    let (offset, size) = section.file_range()?;
    // Bound the record read even when PE places it alongside other data.
    let bytes = (&cache).read_bytes_at(offset, size.min(1024 * 1024)).ok()?;
    let header = bytes
        .as_chunks::<16>()
        .0
        .iter()
        .position(|chunk| chunk.starts_with(b"\xff Go buildinf:"))?
        * 16;
    if *bytes.get(header + 15)? & 0x02 == 0 || Instant::now() >= deadline {
        return None;
    }
    let (version, rest) = take_go_build_string(bytes.get(header + 32..)?)?;
    let (module, _) = take_go_build_string(rest)?;
    if !version.starts_with(b"go")
        || !(matches_main_module(module) || cfg!(windows) && module.is_empty())
        || Instant::now() >= deadline
    {
        return None;
    }
    #[cfg(windows)]
    if !eliot_plugin::install::authenticode_signer_matches(
        &file,
        program,
        "Google LLC",
        "Google LLC",
    ) {
        return None;
    }
    (Instant::now() < deadline).then_some(())
}

#[cfg(windows)]
fn is_windows_console<'data>(image: &object::File<'data, impl object::ReadRef<'data>>) -> bool {
    use object::read::pe::{ImageNtHeaders, ImageOptionalHeader};
    let subsystem = match image {
        object::File::Pe32(pe) => pe.nt_headers().optional_header().subsystem(),
        object::File::Pe64(pe) => pe.nt_headers().optional_header().subsystem(),
        _ => return false,
    };
    subsystem == object::pe::IMAGE_SUBSYSTEM_WINDOWS_CUI
}

#[cfg(not(all(target_os = "linux", target_arch = "x86_64")))]
fn matches_main_module(module: &[u8]) -> bool {
    // Go's cmd/go/internal/modload frames the tab-separated module records.
    let Some(module) = module
        .strip_prefix(b"\x30\x77\xaf\x0c\x92\x74\x08\x02\x41\xe1\xc1\x07\xe6\xd6\x18\xe6")
        .and_then(|record| {
            record.strip_suffix(b"\xf9\x32\x43\x31\x86\x18\x20\x72\x00\x82\x42\x10\x41\x16\xd8\xf2")
        })
    else {
        return false;
    };
    module.split(|byte| *byte == b'\n').any(|line| {
        line.strip_prefix(b"mod\t")
            .and_then(|record| record.split(|byte| *byte == b'\t').next())
            == Some(b"google-antigravity/antigravity-cli")
    })
}

#[cfg(not(all(target_os = "linux", target_arch = "x86_64")))]
fn take_go_build_string(input: &[u8]) -> Option<(&[u8], &[u8])> {
    let mut len = 0;
    // The caller caps the whole buffer to 1 MiB, so four base-128 bytes suffice.
    for (index, &byte) in input.iter().take(4).enumerate() {
        len |= usize::from(byte & 0x7f) << (index * 7);
        if byte < 0x80 {
            return input.get(index + 1..)?.split_at_checked(len);
        }
    }
    None
}

pub(crate) fn candidate_paths() -> core::Result<Vec<PathBuf>> {
    if let Some(found) = find_on_path("agy.exe").or_else(|| find_on_path("agy")) {
        let path = found.to_string_lossy().into_owned();
        if !is_script_wrapper(&path) && Path::new(&path).is_absolute() {
            return Ok(vec![found]);
        }
    }
    Ok(Vec::new())
}

fn searched_locations() -> Vec<String> {
    let mut searched: Vec<String> = vec!["agy.exe on PATH".to_owned()];
    if cfg!(not(windows)) {
        searched.push("agy on PATH".to_owned());
    }
    // An IDE-only install is reported with actionable guidance: name where
    // the IDE was seen so the message points at the fix without launching it.
    for local in local_roots() {
        let mut native = local;
        for segment in IDE_HINT_SUBPATH {
            native = native.join(segment);
        }
        searched.push(native.to_string_lossy().into_owned());
    }
    searched
}

fn not_found_error(_any_candidates: bool, searched: &[String]) -> core::Error {
    core::Error::new(
        ErrorCode::Unsupported,
        format!(
            "antigravity native executable was not found; searched {}",
            searched.join(", ")
        ),
    )
}

/// Error for an `agy`-less install. The IDE path, when seen, is named for
/// guidance only: it is never returned, executed or version-probed.
fn ide_missing_error(ide: &str, searched: &[String]) -> core::Error {
    core::Error::new(
        ErrorCode::Unsupported,
        format!(
            "antigravity native CLI `agy` was not found on PATH; the Antigravity IDE at {ide} does not implement the required native ACP/model CLI and is never launched for discovery. Install the `agy` CLI and put it on PATH; searched {}",
            searched.join(", ")
        ),
    )
}

/// Typed refusal for an IDE-named Antigravity cmd: named for guidance only,
/// never returned, executed or version-probed.
fn ide_unsupported_error(cmd: &str) -> core::Error {
    core::Error::new(
        ErrorCode::Unsupported,
        format!(
            "antigravity cmd points at the Antigravity IDE ({cmd}), which does not implement the required native ACP/model CLI and is never launched for discovery; install the `agy` CLI and put it on PATH"
        ),
    )
}
