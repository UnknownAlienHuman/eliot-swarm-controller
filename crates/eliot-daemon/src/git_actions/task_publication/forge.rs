//! GitHub Task PR and external CI readback operations.
use super::*;
use serde_json::json;

pub(crate) async fn task_pr_repository(
    gh: &ProjectGitHubCliView,
    endpoint: &str,
    workspace: &str,
    policy: &Arc<SecretPolicy>,
    cancellation: watch::Receiver<bool>,
) -> Result<u64> {
    verify_github_integration(gh, endpoint)?;
    let path = format!("repos/{}", gh.repository);
    let args = [
        "api",
        "--hostname",
        gh.host.as_str(),
        "--method",
        "GET",
        "-H",
        TASK_PR_API_VERSION,
        path.as_str(),
    ];
    let value = task_gh_json(gh, &args, Vec::new(), workspace, policy, cancellation).await?;
    value
        .get("id")
        .and_then(Value::as_u64)
        .filter(|id| *id != 0)
        .ok_or_else(|| {
            Error::new(
                ErrorCode::SourceIntegrity,
                "GitHub repository id is invalid",
            )
        })
}

/// Read the configured external CI evidence for one immutable outgoing OID.
///
/// The forge response is deliberately reduced to the Store's observation
/// shape.  No remote URL, raw response, or unrecognised provider literal is
/// retained.  A malformed or incomplete probe is unreadable for every
/// requirement of that kind; an empty, complete result is missing.
pub(crate) async fn read_task_external_ci(
    gh: &ProjectGitHubCliView,
    oid: &str,
    requirements: &BTreeMap<String, eliot_core::api::ExternalCiCheck>,
    workspace: &str,
    policy: &Arc<SecretPolicy>,
    cancellation: watch::Receiver<bool>,
) -> BTreeMap<String, eliot_store::ExternalCiObservation> {
    use eliot_core::api::ExternalCiKind::{CheckRun, CommitStatus};
    use eliot_store::ExternalCiObservation;

    if !is_git_oid(oid) || gh.validate().is_err() || validate_github_paths(gh).is_err() {
        return requirements
            .keys()
            .map(|key| (key.clone(), ExternalCiObservation::unreadable()))
            .collect();
    }
    let fetch = |kind, cancellation| async move {
        if !requirements.values().any(|check| check.kind == kind) {
            return None;
        }
        let route = match kind {
            CheckRun => "check-runs",
            CommitStatus => "statuses",
        };
        let path = format!("repos/{}/commits/{oid}/{route}", gh.repository);
        let mut args = vec![
            "api",
            "--hostname",
            &gh.host,
            "--method",
            "GET",
            "-H",
            TASK_PR_API_VERSION,
            "--paginate",
            "--slurp",
            "-f",
            "per_page=100",
            &path,
        ];
        if kind == CheckRun {
            args.extend(["-f", "filter=latest"]);
        }
        task_gh_json(gh, &args, Vec::new(), workspace, policy, cancellation)
            .await
            .ok()
    };
    let (check_runs, statuses) = tokio::join!(
        fetch(CheckRun, cancellation.clone()),
        fetch(CommitStatus, cancellation)
    );
    let check_runs = check_runs.as_ref().and_then(github_check_rows);
    let statuses = statuses.as_ref().and_then(github_status_rows);

    requirements
        .iter()
        .map(|(key, check)| {
            let observation = match check.kind {
                CheckRun => check_runs
                    .as_deref()
                    .and_then(|rows| observe_check_run(rows, oid, check)),
                CommitStatus => statuses
                    .as_deref()
                    .and_then(|rows| observe_commit_status(rows, check)),
            }
            .unwrap_or_else(ExternalCiObservation::unreadable);
            (key.clone(), observation)
        })
        .collect()
}

/// Read the PR's reviews, review comments and issue comments for owner
/// remarks newer than the task's last send of this PR, joined into one
/// finding text. A failed or malformed read contributes nothing for its
/// stream. No read state is kept anywhere: after a return the task sends
/// the PR again, and its newer send stamp leaves these texts behind.
pub(crate) async fn read_task_pr_remarks(
    gh: &ProjectGitHubCliView,
    target: &eliot_store::TaskPrRemarkTarget,
    workspace: &str,
    policy: &Arc<SecretPolicy>,
    cancellation: watch::Receiver<bool>,
) -> Option<String> {
    if gh.validate().is_err() || validate_github_paths(gh).is_err() {
        return None;
    }
    let fetch = |path: String, cancellation: watch::Receiver<bool>| async move {
        let args = [
            "api",
            "--hostname",
            gh.host.as_str(),
            "--method",
            "GET",
            "-H",
            TASK_PR_API_VERSION,
            "--paginate",
            "--slurp",
            "-f",
            "per_page=100",
            path.as_str(),
        ];
        task_gh_json(gh, &args, Vec::new(), workspace, policy, cancellation)
            .await
            .ok()
    };
    let (reviews, comments, issue_comments) = tokio::join!(
        fetch(
            format!("repos/{}/pulls/{}/reviews", gh.repository, target.number),
            cancellation.clone()
        ),
        fetch(
            format!("repos/{}/pulls/{}/comments", gh.repository, target.number),
            cancellation.clone()
        ),
        fetch(
            format!("repos/{}/issues/{}/comments", gh.repository, target.number),
            cancellation
        )
    );
    parse_pr_remarks(
        reviews.as_ref(),
        comments.as_ref(),
        issue_comments.as_ref(),
        target.published_at_ms,
    )
}

/// Every owner text from the three streams newer than the last send,
/// oldest first, joined into one finding; a review comment carries its
/// file and line ahead of its text. Nothing qualifies, nothing is read:
/// the result is None.
fn parse_pr_remarks(
    reviews: Option<&Value>,
    comments: Option<&Value>,
    issue_comments: Option<&Value>,
    since_ms: i64,
) -> Option<String> {
    let mut remarks: Vec<(i64, String)> = Vec::new();
    if let Some(rows) = reviews.and_then(github_remark_rows) {
        for row in rows {
            let Some((at_ms, body)) = remark_fields(row, "submitted_at") else {
                continue;
            };
            remarks.push((at_ms, body));
        }
    }
    if let Some(rows) = comments.and_then(github_remark_rows) {
        for row in rows {
            let Some((at_ms, body)) = remark_fields(row, "created_at") else {
                continue;
            };
            let place = match (
                row.get("path").and_then(Value::as_str),
                row.get("line")
                    .and_then(Value::as_u64)
                    .or_else(|| row.get("original_line").and_then(Value::as_u64)),
            ) {
                (Some(path), Some(line)) => format!("{path}:{line}"),
                (Some(path), None) => path.to_owned(),
                _ => String::new(),
            };
            let text = if place.is_empty() {
                body
            } else {
                format!("{place}: {body}")
            };
            remarks.push((at_ms, text));
        }
    }
    if let Some(rows) = issue_comments.and_then(github_remark_rows) {
        for row in rows {
            let Some((at_ms, body)) = remark_fields(row, "created_at") else {
                continue;
            };
            remarks.push((at_ms, body));
        }
    }
    remarks.retain(|(at_ms, _)| *at_ms > since_ms);
    remarks.sort_by_key(|(at_ms, _)| *at_ms);
    let texts: Vec<&str> = remarks.iter().map(|(_, text)| text.as_str()).collect();
    if texts.is_empty() {
        None
    } else {
        Some(texts.join("\n\n"))
    }
}

/// One remark row reduced to (time, body), or None when the row is not an
/// owner's own remark: another association, Swarm's own marked text, or
/// no text at all.
fn remark_fields(row: &Value, time_key: &str) -> Option<(i64, String)> {
    if row.get("author_association").and_then(Value::as_str) != Some("OWNER") {
        return None;
    }
    let body = row.get("body")?.as_str()?.to_owned();
    if body.trim().is_empty() || body.contains("<!-- swarm-pr:") {
        return None;
    }
    let at_ms = eliot_core::parse_rfc3339_timestamp_ms(row.get(time_key)?.as_str()?)?;
    Some((at_ms, body))
}

fn github_remark_rows(value: &Value) -> Option<Vec<&Value>> {
    let mut rows = Vec::new();
    for page in value.as_array()? {
        rows.extend(page.as_array()?);
    }
    Some(rows)
}

fn github_check_rows(value: &Value) -> Option<Vec<&Value>> {
    let pages = value.as_array()?.as_slice();
    let expected = usize::try_from(pages.first()?.get("total_count")?.as_u64()?).ok()?;
    let mut rows = Vec::new();
    for page in pages {
        if page.get("total_count")?.as_u64()? != expected as u64 {
            return None;
        }
        rows.extend(page.get("check_runs")?.as_array()?);
    }
    (rows.len() == expected).then_some(rows)
}

fn github_status_rows(value: &Value) -> Option<Vec<&Value>> {
    let pages = value.as_array()?;
    if pages.is_empty() {
        return None;
    }
    let mut rows = Vec::new();
    for page in pages {
        rows.extend(page.as_array()?);
    }
    Some(rows)
}

fn observe_check_run(
    rows: &[&Value],
    oid: &str,
    check: &eliot_core::api::ExternalCiCheck,
) -> Option<eliot_store::ExternalCiObservation> {
    use eliot_store::ExternalCiState::*;
    let mut selected = None;
    let mut wrong_producer = None;
    for row in rows.iter().copied() {
        if row.get("head_sha")?.as_str()? != oid {
            return None;
        }
        if row.get("name")?.as_str()? != check.name {
            continue;
        }
        let id = native_ci_id(row.get("id"))?;
        let producer = native_ci_id(row.get("app").and_then(|app| app.get("id")));
        if check
            .producer_id
            .is_some_and(|expected| producer != Some(expected))
        {
            wrong_producer = Some(ci_observation(WrongProducer, Some(id), producer, None));
            continue;
        }
        if selected.replace((row, id, producer)).is_some() {
            return None;
        }
    }
    let Some((row, id, producer)) = selected else {
        return wrong_producer.or_else(|| Some(ci_observation(Missing, None, None, None)));
    };
    let (state, result) = match row.get("status")?.as_str()? {
        "completed" => match row.get("conclusion")?.as_str()? {
            "success" => (Passed, "success"),
            code @ ("failure" | "neutral" | "cancelled" | "skipped" | "timed_out"
            | "action_required" | "startup_failure" | "stale") => (Failed, code),
            _ => return None,
        },
        status @ ("queued" | "in_progress" | "requested" | "waiting" | "pending") => {
            (Pending, status)
        }
        _ => return None,
    };
    Some(ci_observation(state, Some(id), producer, Some(result)))
}

fn observe_commit_status(
    rows: &[&Value],
    check: &eliot_core::api::ExternalCiCheck,
) -> Option<eliot_store::ExternalCiObservation> {
    use eliot_store::ExternalCiState::*;
    // GitHub returns the newest status first for a case-insensitive context.
    for row in rows {
        if !row
            .get("context")?
            .as_str()?
            .eq_ignore_ascii_case(&check.name)
        {
            continue;
        }
        let id = native_ci_id(row.get("id"))?;
        let producer = native_ci_id(row.get("creator").and_then(|creator| creator.get("id")));
        if check
            .producer_id
            .is_some_and(|expected| producer != Some(expected))
        {
            return Some(ci_observation(WrongProducer, Some(id), producer, None));
        }
        let (state, result) = match row.get("state")?.as_str()? {
            "success" => (Passed, "success"),
            "pending" => (Pending, "pending"),
            code @ ("failure" | "error") => (Failed, code),
            _ => return None,
        };
        return Some(ci_observation(state, Some(id), producer, Some(result)));
    }
    Some(ci_observation(Missing, None, None, None))
}

fn native_ci_id(value: Option<&Value>) -> Option<u64> {
    value.and_then(Value::as_u64).filter(|id| *id > 0)
}

fn ci_observation(
    state: eliot_store::ExternalCiState,
    native_id: Option<u64>,
    producer_id: Option<u64>,
    result: Option<&str>,
) -> eliot_store::ExternalCiObservation {
    eliot_store::ExternalCiObservation {
        state,
        native_id,
        producer_id,
        result: result.map(str::to_owned),
    }
}

async fn list_task_prs(
    gh: &ProjectGitHubCliView,
    head_ref: &str,
    base_ref: &str,
    state: &str,
    workspace: &str,
    policy: &Arc<SecretPolicy>,
    cancellation: watch::Receiver<bool>,
) -> Result<Value> {
    let owner = gh.repository.split('/').next().ok_or_else(|| {
        Error::new(
            ErrorCode::Invalid,
            "GitHub repository must contain an owner",
        )
    })?;
    let head = format!("{owner}:{}", head_ref);
    let head_query = format!("head={head}");
    let base_query = format!("base={}", base_ref);
    let path = format!("repos/{}/pulls", gh.repository);
    let args = [
        "api",
        "--hostname",
        gh.host.as_str(),
        "--method",
        "GET",
        "-H",
        TASK_PR_API_VERSION,
        "--paginate",
        "--slurp",
        "-f",
        state,
        "-f",
        "per_page=100",
        "-f",
        head_query.as_str(),
        "-f",
        base_query.as_str(),
        path.as_str(),
    ];
    task_gh_json(gh, &args, Vec::new(), workspace, policy, cancellation).await
}

pub(crate) async fn read_task_pr(
    gh: &ProjectGitHubCliView,
    intent: &eliot_store::TaskPrIntent,
    before_send: bool,
    workspace: &str,
    policy: &Arc<SecretPolicy>,
    cancellation: watch::Receiver<bool>,
) -> Result<TaskPrRead> {
    gh.validate()?;
    validate_github_paths(gh)?;
    let value = list_task_prs(
        gh,
        &intent.head_ref,
        &intent.base_ref,
        "state=all",
        workspace,
        policy,
        cancellation,
    )
    .await?;
    let pages = value.as_array().ok_or_else(|| {
        Error::new(
            ErrorCode::SourceIntegrity,
            "GitHub PR readback is not paginated JSON",
        )
    })?;
    let mut found = None;
    let mut closed_history = false;
    for page in pages {
        let rows = page.as_array().ok_or_else(|| {
            Error::new(ErrorCode::SourceIntegrity, "GitHub PR page is not an array")
        })?;
        for row in rows.iter().filter(|row| task_pr_row_has_refs(row, intent)) {
            // A closed predecessor cannot compete with the one open binding.
            // Closed history alone still does not authorize a new create.
            if before_send && row["state"] == "closed" {
                closed_history = true;
                continue;
            }
            let Ok(Some(mut receipt)) = task_pr_receipt(row, intent.repository_id) else {
                return Ok(TaskPrRead::Conflict);
            };
            if found.is_some()
                || receipt.head_oid != intent.head_oid
                || intent.previous.as_ref().is_some_and(|previous| {
                    receipt.id != previous.id || receipt.number != previous.number
                })
            {
                return Ok(TaskPrRead::Conflict);
            }
            let title = row.get("title").and_then(Value::as_str);
            let body = match row.get("body") {
                Some(Value::Null) => Some(""),
                value => value.and_then(Value::as_str),
            };
            let digest = title
                .zip(body)
                .map(|(title, body)| task_pr_text_digest(title, body));
            let prior = intent.previous.as_ref().is_some_and(|previous| {
                !previous.operation_marker.is_empty()
                    && receipt.operation_marker == previous.operation_marker
                    && receipt.candidate_digest == previous.candidate_digest
                    && match &previous.text_digest {
                        Some(expected) => digest.as_ref() == Some(expected),
                        None => {
                            body == Some(
                                task_pr_body(
                                    &previous.operation_marker,
                                    &previous.candidate_digest,
                                    "Managed by Swarm.",
                                )
                                .as_str(),
                            )
                        }
                    }
            });
            let current = receipt.operation_marker == intent.operation_marker
                && receipt.candidate_digest == intent.candidate_digest;
            found = Some(if before_send && !prior {
                if row["state"] != "open" || digest.is_none() {
                    return Ok(TaskPrRead::Conflict);
                }
                // No mutation was sent. Retain only recognized publication
                // metadata, never arbitrary user text from a marker.
                if Ulid::from_string(&receipt.operation_marker).is_err()
                    || receipt.candidate_digest.len() != 64
                    || !receipt
                        .candidate_digest
                        .bytes()
                        .all(|b| b.is_ascii_hexdigit())
                {
                    receipt.operation_marker.clear();
                    receipt.candidate_digest.clear();
                }
                receipt.text_digest = digest;
                TaskPrRead::Adopt(receipt)
            } else if current {
                if let Some(text) = &intent.text {
                    if title != Some(text.title.as_str())
                        || body
                            != Some(
                                task_pr_body(
                                    &intent.operation_marker,
                                    &intent.candidate_digest,
                                    &text.description,
                                )
                                .as_str(),
                            )
                    {
                        return Ok(TaskPrRead::Conflict);
                    }
                    receipt.text_digest = digest;
                }
                TaskPrRead::Match(receipt)
            } else if prior && row["state"] == "open" {
                TaskPrRead::Prior
            } else {
                return Ok(TaskPrRead::Conflict);
            });
        }
    }
    Ok(found.unwrap_or(if closed_history {
        TaskPrRead::Conflict
    } else {
        TaskPrRead::Absent
    }))
}

pub(crate) async fn read_cleanup_pr(
    gh: &ProjectGitHubCliView,
    remote: &PublicationTarget,
    head: &str,
    expected: &str,
    closing: Option<(u64, u64, Option<u64>)>,
    policy: &Arc<SecretPolicy>,
    cancellation: watch::Receiver<bool>,
) -> Result<Option<u64>> {
    gh.validate()?;
    validate_github_paths(gh)?;
    remote.validate()?;
    validate_publication_branch_ref(&format!("refs/heads/{head}"))?;
    let workspace = &remote.canonical_checkout;
    let repository_id = task_pr_repository(
        gh,
        &remote.endpoint,
        workspace,
        policy,
        cancellation.clone(),
    )
    .await?;
    if gh.base_ref != "main" || closing.is_some_and(|(_, repo, _)| repo != repository_id) {
        return Err(not_allowed("GitHub cleanup repository or base changed"));
    }
    let invalid = || {
        Error::new(
            ErrorCode::SourceIntegrity,
            "GitHub cleanup PR identity or state is ambiguous",
        )
    };
    let check = |row: &Value| -> Result<u64> {
        if row.pointer("/head/repo/id").and_then(Value::as_u64) != Some(repository_id)
            || row.pointer("/base/repo/id").and_then(Value::as_u64) != Some(repository_id)
            || row.pointer("/head/ref").and_then(Value::as_str) != Some(head)
            || row.pointer("/base/ref").and_then(Value::as_str) != Some("main")
            || row.pointer("/head/sha").and_then(Value::as_str) != Some(expected)
        {
            return Err(invalid());
        }
        row["number"]
            .as_u64()
            .filter(|n| *n > 0)
            .ok_or_else(invalid)
    };
    if let Some((number, _, expected_id)) = closing {
        let path = format!("repos/{}/pulls/{number}", gh.repository);
        let args = [
            "api",
            "--hostname",
            &gh.host,
            "--method",
            "GET",
            "-H",
            TASK_PR_API_VERSION,
            &path,
        ];
        let row = task_gh_json(gh, &args, Vec::new(), workspace, policy, cancellation).await?;
        if check(&row)? != number || expected_id.is_some_and(|id| row["id"].as_u64() != Some(id)) {
            return Err(invalid());
        }
        return match row["state"].as_str() {
            Some("closed") => Ok(None),
            Some("open") => Ok(Some(number)),
            _ => Err(invalid()),
        };
    }
    let pages = list_task_prs(
        gh,
        head,
        "main",
        "state=open",
        workspace,
        policy,
        cancellation,
    )
    .await?;
    let mut found = None;
    for page in pages
        .as_array()
        .filter(|pages| !pages.is_empty())
        .ok_or_else(invalid)?
    {
        for row in page.as_array().ok_or_else(invalid)? {
            if row["state"] != "open" || found.replace(check(row)?).is_some() {
                return Err(invalid());
            }
        }
    }
    Ok(found)
}

pub(crate) async fn close_cleanup_pr(
    gh: &ProjectGitHubCliView,
    number: u64,
    workspace: &str,
    policy: &Arc<SecretPolicy>,
    cancellation: watch::Receiver<bool>,
    lease: IntegrationLease,
) -> Result<()> {
    let path = format!("repos/{}/pulls/{number}", gh.repository);
    send_pr_request(
        gh,
        ("PATCH", &path),
        json!({"state":"closed"}),
        workspace,
        policy,
        cancellation,
        lease,
    )
    .await
}

fn task_pr_row_has_refs(row: &Value, intent: &eliot_store::TaskPrIntent) -> bool {
    let Some(head) = row.get("head") else {
        return false;
    };
    let Some(base) = row.get("base") else {
        return false;
    };
    head.get("ref").and_then(Value::as_str) == Some(intent.head_ref.as_str())
        && base.get("ref").and_then(Value::as_str) == Some(intent.base_ref.as_str())
}

pub(crate) async fn send_task_pr(
    gh: &ProjectGitHubCliView,
    intent: &eliot_store::TaskPrIntent,
    workspace: &str,
    policy: &Arc<SecretPolicy>,
    cancellation: watch::Receiver<bool>,
    lease: IntegrationLease,
) -> Result<()> {
    gh.validate()?;
    validate_github_paths(gh)?;
    let text = intent.text.as_ref().ok_or_else(|| {
        Error::new(
            ErrorCode::SourceIntegrity,
            "PR intent is missing frozen publication text",
        )
    })?;
    let body = task_pr_body(
        &intent.operation_marker,
        &intent.candidate_digest,
        &text.description,
    );
    let payload = if intent.previous.is_some() {
        json!({"title": text.title, "body": body})
    } else {
        json!({"title": text.title, "body": body, "head": intent.head_ref, "base": intent.base_ref})
    };
    let path = match &intent.previous {
        Some(previous) => format!("repos/{}/pulls/{}", gh.repository, previous.number),
        None => format!("repos/{}/pulls", gh.repository),
    };
    let method = if intent.previous.is_some() {
        "PATCH"
    } else {
        "POST"
    };
    send_pr_request(
        gh,
        (method, &path),
        payload,
        workspace,
        policy,
        cancellation,
        lease,
    )
    .await
}

async fn send_pr_request(
    gh: &ProjectGitHubCliView,
    (method, path): (&str, &str),
    payload: Value,
    workspace: &str,
    policy: &Arc<SecretPolicy>,
    cancellation: watch::Receiver<bool>,
    lease: IntegrationLease,
) -> Result<()> {
    let args = [
        "api",
        "--hostname",
        gh.host.as_str(),
        "--method",
        method,
        "-H",
        TASK_PR_API_VERSION,
        "--input",
        "-",
        path,
    ];
    let command = build_task_gh_command(gh, &args, workspace)?;
    let outcome = run_integration_process_with_input(
        command,
        serde_json::to_vec(&payload)
            .map_err(|_| Error::new(ErrorCode::Invalid, "PR payload cannot be encoded"))?,
        Arc::clone(policy),
        cancellation,
        lease,
    )
    .await;
    match outcome {
        ProcessOutcome::Completed(capture)
            if capture.status.success() && capture.stdout_complete =>
        {
            Ok(())
        }
        ProcessOutcome::Completed(capture)
        | ProcessOutcome::Failed {
            capture: Some(capture),
            ..
        } => Err(Error::new(
            ErrorCode::Unavailable,
            format!("GitHub PR mutation failed: {}", capture.stderr.text.trim()),
        )),
        outcome => Err(Error::new(
            ErrorCode::Unavailable,
            format!("GitHub PR mutation failed: {outcome:?}"),
        )),
    }
}

fn task_pr_body(marker: &str, digest: &str, description: &str) -> String {
    let marker = format!("<!-- swarm-pr:{marker}:{digest} -->");
    if description.is_empty() {
        marker
    } else {
        format!("{marker}\n\n{description}")
    }
}

fn task_pr_text_digest(title: &str, body: &str) -> String {
    sha256_hex(format!("{title}\n\n{body}").as_bytes())
}

fn task_pr_receipt(row: &Value, repository_id: u64) -> Result<Option<eliot_store::TaskPrReceipt>> {
    let Some(head) = row.get("head") else {
        return Ok(None);
    };
    let Some(base) = row.get("base") else {
        return Ok(None);
    };
    let Some(head_repo) = head.get("repo") else {
        return Ok(None);
    };
    let Some(base_repo) = base.get("repo") else {
        return Ok(None);
    };
    if head_repo.get("id").and_then(Value::as_u64) != Some(repository_id)
        || base_repo.get("id").and_then(Value::as_u64) != Some(repository_id)
    {
        return Ok(None);
    }
    let (Some(id), Some(number), Some(head_ref), Some(head_oid), Some(base_ref)) = (
        row.get("id").and_then(Value::as_u64),
        row.get("number").and_then(Value::as_u64),
        head.get("ref").and_then(Value::as_str),
        head.get("sha").and_then(Value::as_str),
        base.get("ref").and_then(Value::as_str),
    ) else {
        return Ok(None);
    };
    if id == 0 || number == 0 {
        return Ok(None);
    }
    // Empty fields express an unmarked native PR. They cannot match a
    // journaled mutation's nonempty operation and Candidate digest.
    let (operation_marker, candidate_digest) = task_pr_marker(row)?.unwrap_or_default();
    Ok(Some(eliot_store::TaskPrReceipt {
        repository_id,
        id,
        number,
        head_ref: head_ref.to_owned(),
        head_oid: head_oid.to_owned(),
        base_ref: base_ref.to_owned(),
        operation_marker: operation_marker.to_owned(),
        candidate_digest: candidate_digest.to_owned(),
        text_digest: None,
    }))
}

fn task_pr_marker(row: &Value) -> Result<Option<(&str, &str)>> {
    let Some(body) = row.get("body").and_then(Value::as_str) else {
        return Ok(None);
    };
    let markers: Vec<_> = body
        .lines()
        .filter(|line| line.starts_with("<!-- swarm-pr:"))
        .collect();
    if markers.is_empty() {
        return Ok(None);
    }
    if markers.len() != 1 || !markers[0].ends_with(" -->") {
        return Err(Error::new(
            ErrorCode::SourceIntegrity,
            "GitHub PR marker is duplicated or malformed",
        ));
    }
    let marker = markers[0];
    let inner = marker
        .strip_prefix("<!-- swarm-pr:")
        .and_then(|s| s.strip_suffix(" -->"))
        .ok_or_else(|| Error::new(ErrorCode::SourceIntegrity, "GitHub PR marker is malformed"))?;
    let (operation_marker, candidate_digest) = inner
        .split_once(':')
        .ok_or_else(|| Error::new(ErrorCode::SourceIntegrity, "GitHub PR marker is malformed"))?;
    if operation_marker.is_empty() || candidate_digest.is_empty() {
        return Err(Error::new(
            ErrorCode::SourceIntegrity,
            "GitHub PR marker is empty",
        ));
    }
    Ok(Some((operation_marker, candidate_digest)))
}

pub(crate) fn validate_github_paths(gh: &ProjectGitHubCliView) -> Result<()> {
    for (path, is_dir) in [
        (Path::new(&gh.program), false),
        (Path::new(&gh.config_dir), true),
    ] {
        let metadata = fs::symlink_metadata(path).map_err(|_| {
            Error::new(
                ErrorCode::Unavailable,
                "configured GitHub CLI path is unavailable",
            )
        })?;
        if metadata.file_type().is_symlink()
            || crate::platform::is_reparse_point(&metadata)
            || metadata.is_dir() != is_dir
            || (!is_dir && !metadata.is_file())
        {
            return Err(Error::new(
                ErrorCode::NotAllowed,
                "configured GitHub CLI path is not an approved file or directory",
            ));
        }
    }
    let canonical_program = fs::canonicalize(&gh.program).map_err(|_| {
        Error::new(
            ErrorCode::Unavailable,
            "configured GitHub CLI is unavailable",
        )
    })?;
    let canonical_config = fs::canonicalize(&gh.config_dir).map_err(|_| {
        Error::new(
            ErrorCode::Unavailable,
            "configured GitHub auth directory is unavailable",
        )
    })?;
    if !canonical_program.is_absolute() || !canonical_config.is_absolute() {
        return Err(Error::new(
            ErrorCode::NotAllowed,
            "configured GitHub CLI paths are not canonical absolute paths",
        ));
    }
    Ok(())
}

async fn task_gh_json(
    gh: &ProjectGitHubCliView,
    args: &[&str],
    stdin: Vec<u8>,
    workspace: &str,
    policy: &Arc<SecretPolicy>,
    cancellation: watch::Receiver<bool>,
) -> Result<Value> {
    let outcome = task_gh_process(gh, args, stdin, workspace, policy, cancellation).await?;
    let ProcessOutcome::Completed(capture) = outcome else {
        return Err(Error::new(
            ErrorCode::Unavailable,
            "GitHub API readback failed",
        ));
    };
    if !capture.status.success() || !capture.stdout_complete {
        return Err(Error::new(
            ErrorCode::Unavailable,
            "GitHub API readback failed",
        ));
    }
    serde_json::from_slice(&capture.stdout).map_err(|_| {
        Error::new(
            ErrorCode::SourceIntegrity,
            "GitHub API response is malformed",
        )
    })
}

async fn task_gh_process(
    gh: &ProjectGitHubCliView,
    args: &[&str],
    stdin: Vec<u8>,
    workspace: &str,
    policy: &Arc<SecretPolicy>,
    cancellation: watch::Receiver<bool>,
) -> Result<ProcessOutcome> {
    let command = build_task_gh_command(gh, args, workspace)?;
    Ok(run_check_process(command, stdin, Arc::clone(policy), cancellation, None, None).await)
}

#[expect(
    clippy::disallowed_types,
    reason = "The Task Forge runner freezes the same noninteractive credential environment for reads and leased sends."
)]
fn build_task_gh_command(
    gh: &ProjectGitHubCliView,
    args: &[&str],
    workspace: &str,
) -> Result<Command> {
    let mut command = build_gh_command(gh, args, workspace)?;
    for variable in [
        "GH_TOKEN",
        "GITHUB_TOKEN",
        "GH_ENTERPRISE_TOKEN",
        "GITHUB_ENTERPRISE_TOKEN",
    ] {
        command.env_remove(variable);
    }
    Ok(command)
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn owner_remarks_after_the_send_join_into_one_finding() {
        // The task last sent the PR at 2026-01-01T00:00:00Z.
        let since_ms = 1_767_225_600_000;
        let reviews = json!([[{
            "id": 101,
            "state": "CHANGES_REQUESTED",
            "body": "Please fix the parser.",
            "submitted_at": "2026-01-01T01:00:00Z",
            "author_association": "OWNER",
            "user": {"login": "owner"}
        }]]);
        let comments = json!([
            [{
                "id": 201,
                "body": "This line panics on empty input.",
                "path": "src/lib.rs",
                "line": 12,
                "original_line": 12,
                "created_at": "2026-01-01T02:00:00Z",
                "author_association": "OWNER",
                "pull_request_review_id": 101,
                "user": {"login": "owner"}
            }],
            [{
                "id": 50,
                "body": "Written before the last send.",
                "path": "src/lib.rs",
                "line": 1,
                "original_line": 1,
                "created_at": "2025-12-31T23:00:00Z",
                "author_association": "OWNER",
                "pull_request_review_id": null,
                "user": {"login": "owner"}
            }]
        ]);
        let issue_comments = json!([[{
            "id": 301,
            "body": "Not the owner.",
            "created_at": "2026-01-01T03:00:00Z",
            "author_association": "MEMBER",
            "user": {"login": "someone"}
        }]]);
        let finding = parse_pr_remarks(
            Some(&reviews),
            Some(&comments),
            Some(&issue_comments),
            since_ms,
        )
        .expect("owner remarks must return the task");
        assert!(finding.contains("Please fix the parser."));
        assert!(finding.contains("src/lib.rs:12"));
        assert!(finding.contains("This line panics on empty input."));
        assert!(!finding.contains("Not the owner."));
        assert!(!finding.contains("Written before the last send."));
    }
}
