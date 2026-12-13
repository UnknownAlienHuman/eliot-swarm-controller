//! GitHub credential and policy readback for the selected Task publication.

use crate::scripts::process::{ProcessOutcome, local_process_command, run_owned_process};
use eliot_core::api::HardenedGitHubBinding;
use eliot_core::{Error, ErrorCode, Result, SecretPolicy};
use reqwest::{Client, StatusCode, header::HeaderMap};
use serde::{Deserialize, Serialize};
use serde_json::{Value, json};
use std::{
    collections::{BTreeMap, BTreeSet},
    io::{self, BufRead, Read, Write},
    path::Path,
    sync::Arc,
    time::Duration,
};
use tokio::sync::watch;

pub const HELPER: &str = "internal-hardened-github";
const REQUEST: &str = "ELIOT_HARDENED_GITHUB_REQUEST";
const API_VERSION: &str = "2026-03-10";
const MAX_RESPONSE: usize = 256 * 1024;
const TIMEOUT: Duration = Duration::from_secs(30);

#[derive(Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub(in crate::git_actions) enum Effect {
    Main,
    PullRequest,
}

#[derive(Serialize, Deserialize)]
struct HelperRequest {
    binding: HardenedGitHubBinding,
    effect: Effect,
    expected: Option<String>,
}

pub(super) fn refuse(reason: &str, message: &str) -> Error {
    Error::new(ErrorCode::Unsupported, message).with_where(format!("publication.hardened.{reason}"))
}

pub(super) fn require_capabilities(binding: &HardenedGitHubBinding) -> Result<()> {
    binding.validate().map_err(|_| {
        refuse(
            "target",
            "Hardened publication requires the approved GitHub repository and main ref",
        )
    })?;
    if binding.policy.require_os_isolation {
        return Err(refuse(
            "os",
            "The publication process has no verified OS isolation",
        ));
    }
    if binding.policy.require_network_isolation {
        return Err(refuse(
            "network",
            "The publication process has no verified network isolation",
        ));
    }
    Ok(())
}

pub(in crate::git_actions) fn git_helper_argument() -> Result<String> {
    let program = crate::git_monitor::git_path_argument(&current_exe()?)?.replace('\'', "'\\''");
    Ok(format!("!exec '{program}' {HELPER}"))
}

fn current_exe() -> Result<std::path::PathBuf> {
    std::env::current_exe()
        .map_err(|_| refuse("credential", "The isolated forge executable is unavailable"))
}

#[expect(
    clippy::disallowed_types,
    reason = "Bind nonsecret scope to the isolated Git and forge children."
)]
pub(in crate::git_actions) fn bind_helper(
    command: &mut tokio::process::Command,
    binding: &HardenedGitHubBinding,
    effect: Effect,
    expected: Option<&str>,
) -> Result<()> {
    let request = serde_json::to_string(&HelperRequest {
        binding: binding.clone(),
        effect,
        expected: expected.map(str::to_owned),
    })
    .map_err(|_| refuse("target", "Cannot encode the hardened publication binding"))?;
    command.env(REQUEST, request);
    Ok(())
}

pub(super) async fn qualify(
    binding: &HardenedGitHubBinding,
    effect: Effect,
    view: &Path,
    secrets: Arc<SecretPolicy>,
    shutdown: watch::Receiver<bool>,
) -> Result<String> {
    require_capabilities(binding)?;
    let mut command = local_process_command(current_exe()?)?;
    command.current_dir(view).args([HELPER, "qualify"]);
    bind_helper(&mut command, binding, effect, None)?;
    match run_owned_process(command, Vec::new(), TIMEOUT, secrets, shutdown).await {
        ProcessOutcome::Completed(capture)
            if capture.custody_proven() && capture.stdout_complete =>
        {
            serde_json::from_slice::<Result<String>>(&capture.stdout)
                .map_err(|_| refuse("policy", "The GitHub qualification evidence was incomplete"))?
        }
        _ => Err(refuse(
            "policy",
            "The GitHub qualification process did not return verified evidence",
        )),
    }
}

/// The qualify reply is nonsecret. Only the Git credential protocol receives the token.
pub async fn helper_stdio(action: &str) -> Result<()> {
    if matches!(action, "store" | "erase") {
        return Ok(());
    }
    let request: HelperRequest = std::env::var(REQUEST)
        .ok()
        .filter(|value| value.len() <= 24 * 1024)
        .and_then(|value| serde_json::from_str(&value).ok())
        .ok_or_else(|| refuse("target", "Hardened publication scope is missing"))?;
    match action {
        "qualify" => {
            let reply =
                tokio::time::timeout(TIMEOUT, credential(&request.binding, Some(request.effect)))
                    .await
                    .unwrap_or_else(|_| Err(refuse("unreadable", "GitHub qualification timed out")))
                    .and_then(|(_, evidence)| {
                        evidence.ok_or_else(|| {
                            refuse("policy", "GitHub qualification evidence is missing")
                        })
                    });
            serde_json::to_writer(io::stdout().lock(), &reply)
                .map_err(|_| refuse("policy", "Cannot write GitHub qualification evidence"))
        }
        "get" => {
            let mut input = String::new();
            for line in io::stdin().lock().take(4096).lines() {
                let line = line.map_err(|_| refuse("target", "Invalid Git credential request"))?;
                if line.is_empty() {
                    break;
                }
                input.push_str(&line);
                input.push('\n');
            }
            let fields: BTreeMap<_, _> = input
                .lines()
                .filter_map(|line| line.split_once('='))
                .collect();
            let path = format!("{}.git", request.binding.cli.repository);
            if fields.get("protocol") != Some(&"https")
                || fields.get("host") != Some(&"github.com")
                || !fields
                    .get("path")
                    .is_some_and(|value| value.eq_ignore_ascii_case(&path))
            {
                return Err(refuse(
                    "target",
                    "Git requested a credential outside the qualified repository",
                ));
            }
            let effect = request.expected.as_ref().map(|_| request.effect);
            let (token, evidence) =
                tokio::time::timeout(TIMEOUT, credential(&request.binding, effect))
                    .await
                    .map_err(|_| refuse("credential", "GitHub credential check timed out"))??;
            if evidence != request.expected {
                return Err(refuse(
                    "policy",
                    "GitHub publication policy changed after admission",
                ));
            }
            writeln!(
                io::stdout().lock(),
                "username=x-access-token\npassword={token}\n"
            )
            .map_err(|_| refuse("credential", "Cannot provide the scoped Git credential"))
        }
        _ => Err(refuse("target", "Unsupported forge helper operation")),
    }
}

async fn credential(
    binding: &HardenedGitHubBinding,
    effect: Option<Effect>,
) -> Result<(String, Option<String>)> {
    require_capabilities(binding)?;
    if effect == Some(Effect::PullRequest) && binding.policy.app.is_some() {
        return Err(refuse(
            "actor",
            "Hardened pull-request publication requires the approved GitHub CLI user",
        ));
    }
    let write = effect.is_some();
    let http = Client::builder()
        .https_only(true)
        .no_proxy()
        .redirect(reqwest::redirect::Policy::none())
        .timeout(Duration::from_secs(6))
        .build()
        .map_err(|_| refuse("policy", "Cannot open the GitHub HTTPS reader"))?;
    let repo_path = format!("/repos/{}", binding.cli.repository);
    let owner_token = if binding.policy.app.is_none() || write {
        Some(cli_token(binding).await?)
    } else {
        None
    };
    let evidence = if let Some(effect) = effect {
        let token = owner_token.as_deref().expect("policy reader is selected");
        Some(policy_receipt(&http, token, &repo_path, binding, effect).await?)
    } else {
        None
    };
    let token = if let Some(app) = &binding.policy.app {
        let jwt = checked_token(
            eliot_client::data_dir::read_private_bytes(Path::new(&app.jwt_file), 16 * 1024)
                .map_err(|_| {
                    refuse(
                        "credential",
                        "The selected App JWT file could not be read privately",
                    )
                })?,
        )?;
        let app_identity = github_json(&http, &jwt, "/app").await?;
        if app_identity["id"].as_u64() != Some(binding.policy.actor_id) {
            return Err(refuse(
                "credential",
                "The App JWT belongs to another GitHub App",
            ));
        }
        let scope = if write { "write" } else { "read" };
        let body = json!({"repository_ids": [binding.policy.repository_id], "permissions": {"contents": scope}});
        let endpoint = format!("/app/installations/{}/access_tokens", app.installation_id);
        let (status, _, issued) = read_json(
            api_request(&http, reqwest::Method::POST, &jwt, &endpoint)
                .header(reqwest::header::CONTENT_TYPE, "application/json")
                .body(body.to_string()),
        )
        .await?;
        if status != StatusCode::CREATED
            || !scoped_permissions(&issued["permissions"], scope)
            || !issued["expires_at"]
                .as_str()
                .and_then(|value| value.parse::<jiff::Timestamp>().ok())
                .is_some_and(|expires| {
                    let seconds = expires
                        .as_second()
                        .saturating_sub(jiff::Timestamp::now().as_second());
                    (1..=3660).contains(&seconds)
                })
        {
            return Err(refuse(
                "credential",
                "GitHub did not issue the requested App permissions",
            ));
        }
        let token = checked_token(
            issued["token"]
                .as_str()
                .unwrap_or_default()
                .as_bytes()
                .to_vec(),
        )?;
        let repos = github_json(&http, &token, "/installation/repositories?per_page=2").await?;
        if repos["total_count"].as_u64() != Some(1)
            || !repos["repositories"]
                .as_array()
                .is_some_and(|repos| repos.len() == 1 && matches_repository(&repos[0], binding))
        {
            return Err(refuse(
                "credential",
                "The App token was not restricted to the approved repository",
            ));
        }
        token
    } else {
        let token = owner_token
            .as_deref()
            .expect("owner credential is selected");
        let (status, headers, identity) =
            read_json(api_request(&http, reqwest::Method::GET, token, "/user")).await?;
        let repo = github_json(&http, token, &repo_path).await?;
        if status != StatusCode::OK
            || identity["id"].as_u64() != Some(binding.policy.actor_id)
            || !matches_repository(&repo, binding)
        {
            return Err(refuse(
                "credential",
                "The selected GitHub credential does not match the approved actor and repository access",
            ));
        }
        if write && !has_user_write_scope(&headers, &repo) {
            return Err(refuse(
                "scope",
                "GitHub did not verify both the user and token's repository write authorization",
            ));
        }
        token.to_owned()
    };
    Ok((token, evidence))
}

async fn cli_token(binding: &HardenedGitHubBinding) -> Result<String> {
    let endpoint = format!("https://github.com/{}.git", binding.cli.repository);
    super::verify_github_integration(&binding.cli, &endpoint).map_err(|_| {
        refuse(
            "credential",
            "The selected GitHub CLI or its private configuration is unavailable",
        )
    })?;
    let (_session, cancellation) = watch::channel(false);
    let result = super::run_gh(
        &binding.cli,
        &["auth", "token", "--hostname", "github.com"],
        ".",
        &Arc::new(SecretPolicy::default()),
        Duration::from_secs(5),
        cancellation,
    )
    .await;
    match result {
        Ok(ProcessOutcome::Completed(capture))
            if capture.custody_proven() && capture.stdout_complete =>
        {
            checked_token(capture.stdout)
        }
        _ => Err(refuse(
            "credential",
            "The selected GitHub CLI credential could not be read",
        )),
    }
}

fn checked_token(bytes: Vec<u8>) -> Result<String> {
    let value = String::from_utf8(bytes)
        .map_err(|_| refuse("credential", "GitHub credential is not usable"))?;
    let token = value.trim();
    if token.is_empty()
        || token.len() > 16 * 1024
        || !token
            .bytes()
            .all(|byte| byte.is_ascii_alphanumeric() || b"_.-".contains(&byte))
    {
        return Err(refuse("credential", "GitHub credential is not usable"));
    }
    Ok(token.to_owned())
}

fn scoped_permissions(permissions: &Value, scope: &str) -> bool {
    permissions["contents"].as_str() == Some(scope)
        && permissions.as_object().is_some_and(|grants| {
            grants.iter().all(|(name, value)| {
                name == "contents" || (name == "metadata" && value.as_str() == Some("read"))
            })
        })
}

fn has_user_write_scope(headers: &HeaderMap, repo: &Value) -> bool {
    repo["permissions"]["push"].as_bool() == Some(true)
        && headers
            .get_all("x-oauth-scopes")
            .iter()
            .filter_map(|value| value.to_str().ok())
            .flat_map(|scopes| scopes.split(',').map(str::trim))
            .any(|scope| {
                scope == "repo"
                    || (scope == "public_repo" && repo["private"].as_bool() == Some(false))
            })
}

fn matches_repository(repo: &Value, binding: &HardenedGitHubBinding) -> bool {
    repo["id"].as_u64() == Some(binding.policy.repository_id)
        && repo["full_name"]
            .as_str()
            .is_some_and(|name| name.eq_ignore_ascii_case(&binding.cli.repository))
}

fn api_request(
    client: &Client,
    method: reqwest::Method,
    token: &str,
    path: &str,
) -> reqwest::RequestBuilder {
    client
        .request(method, format!("https://api.github.com{path}"))
        .bearer_auth(token)
        .header(reqwest::header::USER_AGENT, "Eliot-Swarm")
        .header(reqwest::header::ACCEPT, "application/vnd.github+json")
        .header("X-GitHub-Api-Version", API_VERSION)
}

async fn read_json(request: reqwest::RequestBuilder) -> Result<(StatusCode, HeaderMap, Value)> {
    let mut response = request
        .send()
        .await
        .map_err(|_| refuse("unreadable", "GitHub readback is unavailable"))?;
    let status = response.status();
    if status.is_server_error() || status == StatusCode::TOO_MANY_REQUESTS {
        return Err(refuse(
            "unreadable",
            "GitHub readback is temporarily unavailable",
        ));
    }
    let headers = response.headers().clone();
    let mut body = Vec::new();
    while let Some(chunk) = response
        .chunk()
        .await
        .map_err(|_| refuse("unreadable", "GitHub readback was interrupted"))?
    {
        if body.len().saturating_add(chunk.len()) > MAX_RESPONSE {
            return Err(refuse(
                "policy",
                "GitHub readback exceeded its capture bound",
            ));
        }
        body.extend_from_slice(&chunk);
    }
    let data = serde_json::from_slice(&body)
        .map_err(|_| refuse("policy", "GitHub readback was incomplete"))?;
    Ok((status, headers, data))
}

async fn github_json(client: &Client, token: &str, path: &str) -> Result<Value> {
    let (status, _, data) =
        read_json(api_request(client, reqwest::Method::GET, token, path)).await?;
    if matches!(status, StatusCode::UNAUTHORIZED | StatusCode::FORBIDDEN) {
        return Err(refuse(
            "credential",
            "The selected GitHub credential cannot read the requested authority",
        ));
    }
    if status != StatusCode::OK {
        return Err(refuse(
            "policy",
            "GitHub did not return authoritative readback",
        ));
    }
    Ok(data)
}

async fn github_pages(client: &Client, token: &str, path: &str) -> Result<Vec<Value>> {
    let separator = if path.contains('?') { '&' } else { '?' };
    let mut items = Vec::new();
    for page in 1..=4 {
        let data = github_json(
            client,
            token,
            &format!("{path}{separator}per_page=100&page={page}"),
        )
        .await?;
        let page = data
            .as_array()
            .ok_or_else(|| refuse("policy", "GitHub did not return a complete policy list"))?;
        items.extend_from_slice(page);
        if page.len() < 100 {
            return Ok(items);
        }
    }
    Err(refuse(
        "policy",
        "GitHub policy readback exceeded the page bound",
    ))
}

async fn policy_receipt(
    http: &Client,
    token: &str,
    repo: &str,
    binding: &HardenedGitHubBinding,
    effect: Effect,
) -> Result<String> {
    if !matches_repository(&github_json(http, token, repo).await?, binding) {
        return Err(refuse(
            "target",
            "GitHub policy readback identifies another repository",
        ));
    }
    let active = github_pages(http, token, &format!("{repo}/rules/branches/main")).await?;
    let push = github_pages(
        http,
        token,
        &format!("{repo}/rulesets?targets=push&includes_parents=true"),
    )
    .await?;
    let mut ids = BTreeMap::new();
    for item in &active {
        collect_ruleset(
            &mut ids,
            item,
            "ruleset_id",
            "ruleset_source_type",
            "ruleset_source",
        )?;
    }
    for item in &push {
        match item["enforcement"].as_str() {
            Some("active") => collect_ruleset(&mut ids, item, "id", "source_type", "source")?,
            Some("disabled" | "evaluate") => {}
            _ => {
                return Err(refuse(
                    "policy",
                    "GitHub push ruleset enforcement is unreadable",
                ));
            }
        }
    }
    if ids.len() > 16 {
        return Err(refuse(
            "policy",
            "Too many applicable GitHub rulesets to qualify",
        ));
    }
    let mut details = BTreeMap::new();
    for (id, (source_type, source)) in ids {
        let detail = github_json(
            http,
            token,
            &format!("{repo}/rulesets/{id}?includes_parents=true"),
        )
        .await?;
        if detail["id"].as_u64() != Some(id)
            || detail["enforcement"] != "active"
            || detail["source_type"] != source_type
            || detail["source"] != source
        {
            return Err(refuse(
                "policy",
                "An applicable GitHub ruleset changed during readback",
            ));
        }
        details.insert(id, detail);
    }
    let (status, _, classic) = read_json(api_request(
        http,
        reqwest::Method::GET,
        token,
        &format!("{repo}/branches/main/protection"),
    ))
    .await?;
    let classic = match status {
        StatusCode::OK => Some(classic),
        StatusCode::NOT_FOUND if classic["message"] == "Branch not protected" => None,
        _ => {
            return Err(refuse(
                "policy",
                "Classic branch protection could not be established",
            ));
        }
    };
    evaluate_policy(&active, &details, classic.as_ref(), effect)?;
    let mut receipt =
        json!({"binding":binding,"active":active,"rulesets":details,"classic":classic});
    if effect == Effect::PullRequest {
        receipt["effect"] = json!(effect);
    }
    let evidence = serde_json::to_vec(&receipt)
        .map_err(|_| refuse("policy", "Could not bind GitHub policy evidence"))?;
    Ok(eliot_core::task_revision_digest(&evidence))
}

fn collect_ruleset(
    ids: &mut BTreeMap<u64, (String, String)>,
    item: &Value,
    id: &str,
    source_type: &str,
    source: &str,
) -> Result<()> {
    let (Some(id), Some(source_type), Some(source)) = (
        item[id].as_u64(),
        item[source_type].as_str(),
        item[source].as_str(),
    ) else {
        return Err(refuse(
            "policy",
            "An applicable GitHub ruleset has no verified identity",
        ));
    };
    let scope = (source_type.to_owned(), source.to_owned());
    if ids
        .insert(id, scope.clone())
        .is_some_and(|previous| previous != scope)
    {
        return Err(refuse("policy", "GitHub ruleset source evidence conflicts"));
    }
    Ok(())
}

fn evaluate_policy(
    active: &[Value],
    details: &BTreeMap<u64, Value>,
    classic: Option<&Value>,
    effect: Effect,
) -> Result<()> {
    let mut branch_rules = BTreeSet::new();
    for rule in active {
        let Some(kind) = rule["type"].as_str() else {
            return Err(refuse("policy", "An applicable branch rule has no type"));
        };
        require_supported_rule(kind, effect)?;
        if !rule["ruleset_id"]
            .as_u64()
            .and_then(|id| details.get(&id))
            .and_then(|detail| detail["rules"].as_array())
            .is_some_and(|rules| {
                rules.iter().any(|observed| {
                    observed["type"] == kind && observed["parameters"] == rule["parameters"]
                })
            })
        {
            return Err(refuse(
                "policy",
                "An active branch rule did not match its ruleset detail",
            ));
        }
        branch_rules.insert(kind);
    }
    for detail in details.values() {
        let actors = detail["bypass_actors"].as_array().ok_or_else(|| {
            refuse(
                "visibility",
                "GitHub did not disclose every applicable ruleset bypass actor",
            )
        })?;
        if !actors.is_empty() {
            return Err(refuse(
                "bypass",
                "An applicable GitHub ruleset permits bypass",
            ));
        }
        let rules = detail["rules"].as_array().ok_or_else(|| {
            refuse(
                "policy",
                "GitHub did not disclose the applicable ruleset rules",
            )
        })?;
        for rule in rules {
            require_supported_rule(rule["type"].as_str().unwrap_or_default(), effect)?;
        }
    }
    let classic_protects = if let Some(protection) = classic {
        if effect == Effect::Main
            && !protection
                .get("required_pull_request_reviews")
                .is_none_or(Value::is_null)
        {
            return Err(refuse(
                "merge",
                "Classic branch protection requires a pull request merge",
            ));
        }
        if !protection.get("restrictions").is_none_or(Value::is_null) {
            return Err(refuse(
                "policy",
                "Classic branch push allowlists are unsupported by this sender",
            ));
        }
        if protection["enforce_admins"]["enabled"].as_bool() != Some(true)
            || protection["allow_force_pushes"]["enabled"].as_bool() != Some(false)
            || protection["allow_deletions"]["enabled"].as_bool() != Some(false)
            || protection["lock_branch"]["enabled"].as_bool() == Some(true)
        {
            return Err(refuse(
                "policy",
                "Classic branch protection is incompatible or incomplete",
            ));
        }
        true
    } else {
        false
    };
    if !(classic_protects
        || branch_rules.contains("non_fast_forward") && branch_rules.contains("deletion"))
    {
        return Err(refuse(
            "policy",
            "GitHub did not prove no-force and no-delete protections for main",
        ));
    }
    Ok(())
}

fn require_supported_rule(kind: &str, effect: Effect) -> Result<()> {
    match kind {
        "pull_request" | "merge_queue" | "update" if effect == Effect::Main => Err(refuse(
            "merge",
            "GitHub policy does not allow the exact expected-old direct update",
        )),
        "pull_request"
        | "merge_queue"
        | "update"
        | "creation"
        | "deletion"
        | "non_fast_forward"
        | "required_linear_history"
        | "required_status_checks"
        | "required_signatures"
        | "commit_message_pattern"
        | "commit_author_email_pattern"
        | "committer_email_pattern"
        | "branch_name_pattern"
        | "file_path_restriction"
        | "file_extension_restriction"
        | "max_file_path_length"
        | "max_file_size" => Ok(()),
        _ => Err(refuse(
            "policy",
            "An applicable GitHub rule is unsupported by this sender",
        )),
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    // Recorded response fields from the 2026-03-10 GitHub Rules API examples.
    const RECORDED_BRANCH_RULE: &str = r#"{
        "type": "commit_message_pattern",
        "ruleset_source_type": "Repository",
        "ruleset_source": "monalisa/my-repo",
        "ruleset_id": 42,
        "parameters": {"operator": "starts_with", "pattern": "issue"}
    }"#;
    const RECORDED_RULESET: &str = r#"{
        "id": 42, "target": "branch", "source_type": "Repository",
        "source": "monalisa/my-repo", "enforcement": "active",
        "bypass_actors": [{"actor_id": 234, "actor_type": "Team", "bypass_mode": "always"}],
        "rules": [{"type": "commit_author_email_pattern",
                   "parameters": {"operator": "contains", "pattern": "github"}}]
    }"#;

    #[test]
    fn recorded_ruleset_requires_visible_empty_actor_list() {
        let mut detail: Value = serde_json::from_str(RECORDED_RULESET).expect("recorded fixture");
        let recorded: Value = serde_json::from_str(RECORDED_BRANCH_RULE).expect("recorded fixture");
        let active = [
            json!({"type":"non_fast_forward","ruleset_id":42}),
            json!({"type":"deletion","ruleset_id":73}),
            recorded.clone(),
        ];
        detail["rules"] = json!([{"type":"non_fast_forward"},
            {"type":recorded["type"],"parameters":recorded["parameters"]}]);
        let parent = json!({"id":73,"source_type":"Organization","source":"my-org",
            "enforcement":"active","bypass_actors":[],"rules":[{"type":"deletion"}]});
        let fixtures =
            |detail: &Value| BTreeMap::from([(42, detail.clone()), (73, parent.clone())]);
        for mode in ["always", "pull_request", "exempt"] {
            detail["bypass_actors"][0]["bypass_mode"] = json!(mode);
            assert_eq!(
                evaluate_policy(&active, &fixtures(&detail), None, Effect::Main)
                    .unwrap_err()
                    .failure_where
                    .as_deref(),
                Some("publication.hardened.bypass"),
            );
        }
        detail.as_object_mut().unwrap().remove("bypass_actors");
        assert_eq!(
            evaluate_policy(&active, &fixtures(&detail), None, Effect::Main)
                .unwrap_err()
                .failure_where
                .as_deref(),
            Some("publication.hardened.visibility"),
        );
        detail["bypass_actors"] = json!([]);
        assert!(evaluate_policy(&active, &fixtures(&detail), None, Effect::Main).is_ok());
        let mut changed = fixtures(&detail);
        changed.get_mut(&73).unwrap()["rules"] = json!([]);
        assert!(evaluate_policy(&active, &changed, None, Effect::Main).is_err());
    }

    #[test]
    fn direct_sender_refuses_server_side_merge_rules() {
        for kind in ["pull_request", "merge_queue", "update"] {
            assert_eq!(
                evaluate_policy(
                    &[json!({"type":kind})],
                    &BTreeMap::new(),
                    None,
                    Effect::Main
                )
                .unwrap_err()
                .failure_where
                .as_deref(),
                Some("publication.hardened.merge"),
            );
        }
        let protection = json!({
            "enforce_admins":{"enabled":true},
            "allow_force_pushes":{"enabled":false},
            "allow_deletions":{"enabled":false},
            "required_pull_request_reviews":{"required_approving_review_count":1}
        });
        assert!(evaluate_policy(&[], &BTreeMap::new(), Some(&protection), Effect::Main).is_err());
    }

    #[test]
    fn installation_permissions_are_narrow_and_legacy_config_stays_local() {
        assert!(scoped_permissions(
            &json!({"contents":"write","metadata":"read"}),
            "write"
        ));
        assert!(scoped_permissions(
            &json!({"contents":"read","metadata":"read"}),
            "read"
        ));
        assert!(!scoped_permissions(
            &json!({"contents":"write","issues":"write"}),
            "write"
        ));
        assert!(!scoped_permissions(&json!({"contents":"write"}), "read"));
        let old = json!({"remotes":{"origin":"C:/private/test.git"}});
        let project: eliot_core::api::ProjectGitPublicationView =
            serde_json::from_value(old.clone()).unwrap();
        assert!(project.hardened.is_none());
        assert_eq!(serde_json::to_value(project).unwrap(), old);
    }

    #[test]
    fn recorded_oauth_grant_must_cover_the_users_push_permission() {
        let mut scopes = HeaderMap::new();
        let mut repo = json!({"private": false, "permissions": {"push": true}});
        assert!(!has_user_write_scope(&scopes, &repo));
        scopes.insert("x-oauth-scopes", "public_repo, user".parse().unwrap());
        assert!(has_user_write_scope(&scopes, &repo));
        repo["private"] = json!(true);
        assert!(!has_user_write_scope(&scopes, &repo));
        scopes.insert("x-oauth-scopes", "repo, user".parse().unwrap());
        assert!(has_user_write_scope(&scopes, &repo));
        repo["permissions"]["push"] = json!(false);
        assert!(!has_user_write_scope(&scopes, &repo));
    }
}
