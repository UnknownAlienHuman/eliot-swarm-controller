//! One writer, one private Git ref per Task. Legacy Agent refs are read-only.

use crate::git_monitor::GitProbe;
use eliot_core::api::{TaskStatus, TaskSummary};
use eliot_core::{Error, ErrorCode, Result, SecretPolicy};
use eliot_store::{TaskExport, TaskExportFile};
use std::{
    path::{Path, PathBuf},
    time::Duration,
};
use tokio::time::Instant;

const REPO: &str = "work-truth.git";

fn deadline() -> Instant {
    Instant::now() + Duration::from_secs(crate::config::external_timings().work_truth_git_secs)
}

fn unavailable(message: &str) -> Error {
    Error::new(ErrorCode::Unavailable, message)
}

pub(crate) fn existing(data_root: &Path) -> Result<PathBuf> {
    let path = data_root.join(REPO);
    if !path.symlink_metadata().is_ok_and(|m| m.is_dir()) || !path.join("HEAD").is_file() {
        return Err(unavailable("Missing work-truth.git repository"));
    }
    Ok(path)
}

pub(crate) async fn collect_garbage(data_root: &Path) -> Result<()> {
    if data_root.join(REPO).exists() {
        GitProbe::new()?
            .gc_private_repository(&existing(data_root)?, deadline())
            .await?;
    }
    Ok(())
}

pub(crate) async fn export(
    data_root: &Path,
    item: &TaskExport,
    policy: &SecretPolicy,
) -> Result<String> {
    let id = &item.task_id;
    let rev = item.rev;
    let (file, subject, author, body) = match &item.file {
        TaskExportFile::Card(definition, history, requester) => {
            let card = crate::work_truth::render_task_definition(
                id,
                rev,
                definition,
                history.as_ref(),
                policy,
            )?;
            let editor = history.as_ref().map_or(requester, |h| &h.editor);
            (
                "task.md",
                format!("rev {rev}"),
                editor.as_str(),
                format!("{card}\nRequested by: {requester}\n"),
            )
        }
        TaskExportFile::Journal(status, journal) => (
            "journal.md",
            status.clone(),
            "Eliot Swarm",
            format!("# {status}\n{}", policy.payload_text(journal)),
        ),
    };
    let message = format!("Task {id}: {subject}\n");
    // Stable input (including time and parent) gives the same commit if the
    // process died after Git advanced the ref but before Store recorded it.
    let mut input = format!(
        "commit refs/eliot/task-definitions/{id}\nmark :1\ncommitter {author} <swarm@eliot.invalid> {} +0000\ndata {}\n{message}\n",
        item.recorded_at / 1000,
        message.len()
    );
    if let Some(parent) = &item.parent_oid {
        input.push_str(&format!("from {parent}\n"));
    }
    input.push_str(&format!(
        "M 100644 inline tasks/{id}/{file}\ndata {}\n{body}\n\nget-mark :1\ndone\n",
        body.len()
    ));

    if !data_root.join(REPO).exists() && item.parent_oid.is_none() {
        git(
            data_root,
            &["init", "--bare", "--template=", "--quiet", REPO],
            "",
        )
        .await?;
    }
    // Keep the pack: unpacking small imports would spawn git unpack-objects.
    let args = [
        "--git-dir=.",
        "-c",
        "fastimport.unpackLimit=0",
        "fast-import",
        "--quiet",
        "--done",
    ];
    let oid = git(&existing(data_root)?, &args, &input).await?;
    Ok(oid.trim().to_owned())
}

pub(crate) async fn history(data_root: &Path, task: &TaskSummary) -> Result<String> {
    let Some(oid) = task.journal_oid.as_ref().or(task.exported_oid.as_ref()) else {
        return Ok("Git export pending".into());
    };
    let path = format!("tasks/{}", task.task_id);
    let args = [
        "--git-dir=.",
        "log",
        "--reverse",
        "--format=%h %aI %an: %s",
        "--no-ext-diff",
        "--no-textconv",
        "-p",
        oid,
        "--",
        &path,
    ];
    let mut log = git(&existing(data_root)?, &args, "").await?;
    if task.exported_rev != Some(task.rev) {
        log.push_str(&format!("\nGit export pending through rev {}\n", task.rev));
    } else if task.journal_oid.is_none()
        && matches!(task.status, TaskStatus::Done | TaskStatus::Cancelled)
    {
        log.push_str("\nJournal export pending\n");
    }
    Ok(log)
}

async fn git(root: &Path, args: &[&str], input: &str) -> Result<String> {
    let output = GitProbe::new()?
        .workspace_input_with(root, args, &[], None, input.as_bytes(), deadline())
        .await?;
    if output.code != 0 {
        return Err(unavailable("Check work-truth.git and its Task ref"));
    }
    Ok(String::from_utf8_lossy(&output.stdout).into_owned())
}
