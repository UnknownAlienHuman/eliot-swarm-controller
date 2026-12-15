use super::{GitProbe, WorkspaceGit, path_text, unavailable, worktree_registered};
use crate::platform::script_file::{Directory, cleanup::remove_dir_all};
use eliot_core::ErrorCode;
use eliot_core::{Error, Result};
use eliot_store::{IntegrationCustody, ScratchArtifact, ScratchOutcome};
use std::{
    fs,
    io::{ErrorKind, Read},
    path::{Path, PathBuf},
};

pub(super) struct Scratch {
    pub(super) root: PathBuf,
    pub(super) worktree: PathBuf,
    pub(super) index: PathBuf,
    registration: PathBuf,
}

impl Scratch {
    fn paths(data_root: &Path, record: &IntegrationCustody) -> Result<Self> {
        let root = fs::canonicalize(data_root)
            .map_err(|_| unavailable("integration data root is unavailable"))?;
        if path_text(&root)? != record.data_root || Path::new(&record.common_dir).is_relative() {
            return Err(Error::new(
                ErrorCode::NotAllowed,
                "integration custody belongs to another data root",
            ));
        }
        if !ulid::Ulid::from_string(&record.scratch_id)
            .is_ok_and(|id| id.to_string() == record.scratch_id)
        {
            return Err(unavailable("integration scratch identity is invalid"));
        }
        let root = record.path();
        let name = format!("integration-{}", record.scratch_id);
        Ok(Self {
            worktree: root.join(&name),
            index: root.join("index"),
            root,
            registration: Path::new(&record.common_dir).join("worktrees").join(name),
        })
    }

    fn identity(&self) -> Result<String> {
        let dir = Directory::open(&self.root)?;
        #[cfg(windows)]
        return dir.creation_identity();
        #[cfg(not(windows))]
        dir.identity()
    }

    pub(super) async fn allocate(
        data_root: &Path,
        record: &IntegrationCustody,
        store: &crate::rpc_latency::StoreHandle,
        reservation: &ScratchArtifact,
    ) -> Result<Self> {
        let scratch = Self::paths(data_root, record)?;
        if directory_present(&scratch.registration)? {
            return Err(unavailable(
                "integration worktree registration already exists",
            ));
        }
        #[cfg(unix)]
        let create = {
            use std::os::unix::fs::DirBuilderExt;
            fs::DirBuilder::new().mode(0o700).create(&scratch.root)
        };
        #[cfg(not(unix))]
        let create = fs::create_dir(&scratch.root);
        create.map_err(|_| unavailable("integration scratch directory cannot be created"))?;
        let identity = scratch.identity()?;
        store.bind_scratch(reservation, &identity).await?;
        Ok(scratch)
    }
}

pub(crate) fn boot_id() -> Result<String> {
    #[cfg(windows)]
    {
        Ok(crate::platform::windows::legacy_host_boot_id().to_owned())
    }
    #[cfg(unix)]
    {
        crate::platform::unix::host_boot_id()
    }
    #[cfg(not(any(windows, unix)))]
    {
        Err(unavailable(
            "integration process custody is unavailable on this platform",
        ))
    }
}

fn process_closed(record: &IntegrationCustody) -> Result<bool> {
    sender_closed(
        &record.scratch_id,
        &record.boot_id,
        record.armed,
        record.process.as_ref(),
    )
}

pub(crate) fn sender_closed(
    #[cfg_attr(
        not(windows),
        expect(unused_variables, reason = "Windows uses the named Job id")
    )]
    scratch_id: &str,
    #[cfg_attr(
        not(target_os = "linux"),
        expect(
            unused_variables,
            reason = "Linux fences the process group by host boot"
        )
    )]
    sender_boot: &str,
    armed: bool,
    process: Option<&eliot_core::ProcessIdentity>,
) -> Result<bool> {
    if !armed {
        return Ok(true);
    }
    #[cfg(windows)]
    {
        let name = crate::platform::custody::agent_custody_name("integration", scratch_id, 1);
        if !crate::platform::windows::named_job_closed(&name)? {
            return Ok(false);
        }
        if let Some(process) = process {
            return crate::platform::windows::recorded_process_alive_with_snapshot(
                process.pid,
                process.start_time,
            )
            .map(|live| !live);
        }
        Ok(true)
    }
    #[cfg(target_os = "linux")]
    {
        if boot_id()? != sender_boot {
            return Ok(true);
        }
        let Some(process) = process else {
            return Ok(false);
        };
        if eliot_client::platform::linux_process::recorded_process_alive(
            process.pid,
            process.start_time,
        )? {
            return Ok(false);
        }
        crate::platform::unix::recorded_process_group_empty(process.pid)
    }
    #[cfg(not(any(windows, target_os = "linux")))]
    {
        Ok(false)
    }
}

fn directory_present(path: &Path) -> Result<bool> {
    match fs::symlink_metadata(path) {
        Ok(metadata)
            if metadata.is_dir()
                && !metadata.file_type().is_symlink()
                && !crate::platform::is_reparse_point(&metadata) =>
        {
            Ok(true)
        }
        Ok(_) => Err(unavailable(
            "integration cleanup path is not an owned directory",
        )),
        Err(error) if error.kind() == ErrorKind::NotFound => Ok(false),
        Err(_) => Err(unavailable(
            "integration cleanup path could not be inspected",
        )),
    }
}

fn verify_registration_link(scratch: &Scratch) -> Result<()> {
    let pointer = scratch.registration.join("gitdir");
    match fs::symlink_metadata(&pointer) {
        // A crash can interrupt worktree add before the backlink is written.
        Err(error) if error.kind() == ErrorKind::NotFound => return Ok(()),
        Ok(metadata) if metadata.is_file() && !crate::platform::is_reparse_point(&metadata) => {}
        _ => return Err(unavailable("integration worktree backlink is unsafe")),
    }
    let mut text = String::new();
    fs::File::open(&pointer)
        .and_then(|file| file.take(8193).read_to_string(&mut text))
        .map_err(|_| unavailable("integration worktree backlink is unreadable"))?;
    let expected = scratch.worktree.join(".git");
    let observed = text.trim_end_matches(['\r', '\n']);
    #[cfg(windows)]
    let matches = eliot_core::display_path(observed)
        .replace('\\', "/")
        .eq_ignore_ascii_case(&eliot_core::display_path(path_text(&expected)?).replace('\\', "/"));
    #[cfg(not(windows))]
    let matches = observed == path_text(&expected)?;
    if !matches {
        return Err(unavailable(
            "integration worktree backlink names a different checkout",
        ));
    }
    Ok(())
}

/// Read custody once per wake. False means the owner can inspect the retained wait.
pub(crate) async fn reconcile(
    store: &crate::rpc_latency::StoreHandle,
    data_root: &Path,
    command_id: &str,
    policy: &eliot_core::SecretPolicy,
) -> Result<bool> {
    let retained = store.integration_cleanup(command_id).await;
    let (record, mut row) = match retained {
        Ok(Some(pair)) => pair,
        Ok(None) => return Ok(true),
        Err(error) => {
            store
                .retain_integration_cleanup(command_id, &error.sanitized(policy))
                .await?;
            return Ok(false);
        }
    };
    if row.artifact.state == "orphan" {
        return Ok(false);
    }
    // Yield the daemon worker during synchronous filesystem checks and
    // recursive deletion without detaching removal from its custody guard.
    let removal = remove_scratch(store, data_root, &record, &mut row);
    let cleanup =
        tokio::task::block_in_place(|| tokio::runtime::Handle::current().block_on(removal));
    if let Err(error) = cleanup {
        let error = error.sanitized(policy);
        let reason = error.to_string();
        let outcome = match error.code {
            ErrorCode::IdentityChanged | ErrorCode::NotAllowed | ErrorCode::SourceIntegrity => {
                ScratchOutcome::Orphan(&reason)
            }
            _ => ScratchOutcome::Retained(&reason),
        };
        store.settle_scratch(&row, outcome).await?;
        return Ok(false);
    }
    store.complete_integration_cleanup(&row).await?;
    Ok(true)
}

/// Remove only this checkout and its unique Git registration. A repository-wide
/// prune could discard another checkout whose disk is temporarily unavailable.
async fn remove_scratch(
    store: &crate::rpc_latency::StoreHandle,
    data_root: &Path,
    record: &IntegrationCustody,
    row: &mut ScratchArtifact,
) -> Result<()> {
    let scratch = Scratch::paths(data_root, record)?;
    if !process_closed(record)? {
        return Err(Error::new(
            ErrorCode::Busy,
            "integration process custody is still open",
        ));
    }
    if Path::new(&row.artifact.path) != scratch.root {
        return Err(Error::new(
            ErrorCode::IdentityChanged,
            "integration scratch path changed",
        ));
    }
    let (checkout, common_dir) = WorkspaceGit::new()?
        .repository_identity(&record.checkout)
        .await?;
    if checkout != record.checkout || common_dir != record.common_dir {
        return Err(Error::new(
            ErrorCode::NotAllowed,
            "integration repository changed before cleanup",
        ));
    }
    let git = GitProbe::new()?;
    let registry = scratch
        .registration
        .parent()
        .ok_or_else(|| unavailable("integration worktree registry has no parent"))?;
    let registered = directory_present(registry)? && directory_present(&scratch.registration)?;
    // Scratch::paths binds the retained request to this data root. The
    // external registry is the exact repository's uniquely named Git child.
    let registry_pin = registered.then(|| Directory::open(registry)).transpose()?;
    let listed = worktree_registered(&git, Path::new(&checkout), &scratch.worktree).await?;
    if listed && !registered {
        return Err(unavailable(
            "integration worktree has an unexpected Git registration",
        ));
    }
    if registered {
        verify_registration_link(&scratch)?;
    }
    if row.artifact.identity.is_empty() && (registered || directory_present(&scratch.root)?) {
        return Err(Error::new(
            ErrorCode::IdentityChanged,
            "integration scratch has no creation receipt",
        ));
    }
    *row = store.apply(crate::rpc_latency::PlanScratch(row)).await?;
    if directory_present(&scratch.root)? {
        let parent = Directory::open(Path::new(&record.data_root))?;
        if scratch.identity()? != row.artifact.identity {
            return Err(Error::new(
                ErrorCode::IdentityChanged,
                "integration scratch was replaced",
            ));
        }
        remove_dir_all(&parent, &scratch.root).map_err(|_| {
            unavailable("integration checkout or private index removal is incomplete")
        })?;
    }
    if let Some(parent) = registry_pin {
        remove_dir_all(&parent, &scratch.registration)
            .map_err(|_| unavailable("integration worktree registration removal is incomplete"))?;
    }
    if worktree_registered(&git, Path::new(&checkout), &scratch.worktree).await? {
        return Err(unavailable("integration worktree registration remains"));
    }
    Ok(())
}
