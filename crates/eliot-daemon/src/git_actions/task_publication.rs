//! Git transport for journaled Task publication.

use super::*;
use crate::git_integration::IntegrationLease;
use crate::scripts::process::{ProcessFailure, ProcessOutcome, run_integration_process};
use eliot_core::SecretPolicy;
use eliot_store::TaskIntegrationStep;
use std::sync::Arc;

const MAIN: &str = "refs/heads/main";
const READBACK_REF: &str = "refs/eliot/readback/main";
const PUBLICATION_TIMEOUT_MS: i64 = 60_000;

pub(crate) fn cleanup(root: &Path, id: &str) {
    if let Ok(view) = private_view_path(root, id) {
        cleanup_after_settlement(root, &view);
    }
}

pub(crate) async fn freeze(
    registration: &ProjectRegistrationView,
    base: &str,
) -> Result<FrozenGitFetch> {
    let git = registration.git.as_ref().ok_or_else(missing_target)?;
    let endpoint = git
        .publication
        .as_ref()
        .and_then(|policy| policy.remotes.get("origin"))
        .ok_or_else(missing_target)?;
    validate_approved_endpoint(endpoint)?;
    let credential_helper = match git.credential_helper {
        Some(GitCredentialHelper::Manager) => Some(
            resolve_publication_helper(&registration.checkout, &registration.repo_common_dir)
                .await?,
        ),
        None => None,
    };
    let transport = FrozenGitFetch {
        repository: registration.id.clone(),
        registration_revision: registration.revision,
        canonical_checkout: registration.checkout.clone(),
        common_dir: registration.repo_common_dir.clone(),
        remote: "origin".to_owned(),
        endpoint: endpoint.clone(),
        source_ref: MAIN.to_owned(),
        advertised_oid: base.to_owned(),
        tracking_ref: "refs/remotes/eliot-publish/main".to_owned(),
        expected_old_oid: None,
        timeout_ms: PUBLICATION_TIMEOUT_MS,
        credential_helper,
    };
    transport.validate()?;
    Ok(transport)
}

pub(crate) struct PublicationGit {
    process: GitProcessContext,
    view: PathBuf,
    shutdown: watch::Receiver<bool>,
}

#[derive(PartialEq, Eq)]
pub(crate) enum PushReply {
    LeaseLost,
    Other,
}

impl PublicationGit {
    pub(crate) async fn open(
        root: &Path,
        step: &TaskIntegrationStep,
        shutdown: watch::Receiver<bool>,
    ) -> Result<Self> {
        let frozen = &step.transport;
        frozen.validate()?;
        validate_approved_endpoint(&frozen.endpoint)?;
        if frozen.source_ref != MAIN || frozen.advertised_oid != step.candidate.base {
            return Err(not_allowed(
                "Task publication target differs from its frozen input",
            ));
        }
        let git = GitProbe::new()?;
        let repo = repository_binding(&frozen.canonical_checkout, &frozen.common_dir).await?;
        verify_helper_receipt(&git, &repo, frozen.credential_helper.as_ref()).await?;
        if verify_transport_view(root, &step.id, frozen).is_err() {
            ensure_transport_view(
                root,
                &step.id,
                &git,
                &repo,
                frozen,
                operation_deadline(frozen.timeout_ms)?,
                shutdown.clone(),
            )
            .await?;
        }
        let view = private_view_path(root, &step.id)?;
        let object_directory = shared_object_directory(&repo.common_dir)?;
        let process = git_process_context(
            &git,
            &repo,
            &transport_environment(&view),
            frozen.credential_helper.as_ref(),
            endpoint_protocol(&frozen.endpoint)?,
            Some(GitProcessBinding {
                git_dir: view.clone(),
                common_dir: view.clone(),
                work_tree: None,
                object_directory: Some(object_directory),
            }),
        )
        .await?;
        Ok(Self {
            process,
            view,
            shutdown,
        })
    }

    pub(crate) async fn squash(&mut self, step: &TaskIntegrationStep) -> Result<String> {
        let candidate = &step.candidate;
        if ![&candidate.base, &candidate.tree, &candidate.commit]
            .into_iter()
            .all(|oid| is_git_oid(oid))
        {
            return Err(not_allowed("Task squash requires full Git object IDs"));
        }
        let tree = format!("{}^{{tree}}", candidate.commit);
        let checked = self
            .require_success(&["rev-parse", "--verify", &tree])
            .await?;
        if one_line(&checked)? != candidate.tree
            || !self.ancestor(&candidate.base, &candidate.commit).await?
        {
            return Err(not_allowed(
                "Task squash input differs from the checked Candidate",
            ));
        }
        let id = Ulid::from_string(&step.id)
            .map_err(|_| not_allowed("Task squash identity is invalid"))?;
        self.process.commit_date = Some(format!("@{} +0000", id.timestamp_ms() / 1_000));
        let task = &candidate.author.task;
        let message = format!(
            "Integrate task {task}\n\nSwarm-Task: {task}\nSwarm-Gen: {}\n",
            candidate.author.r#gen
        );
        let args = [
            "-c",
            "user.name=Eliot Swarm",
            "-c",
            "user.email=eliot@localhost",
            "commit-tree",
            &candidate.tree,
            "-p",
            &candidate.base,
            "-F",
            "-",
        ]
        .map(OsString::from);
        let result = run_repository_command(
            &self.process,
            &self.view,
            &args,
            message.as_bytes(),
            operation_deadline(PUBLICATION_TIMEOUT_MS)?,
            self.shutdown.clone(),
        )
        .await?;
        let oid = one_line(&successful(result)?)?;
        if !is_git_oid(&oid) || oid == candidate.base {
            return Err(unavailable("Task squash returned an invalid commit"));
        }
        Ok(oid)
    }

    pub(crate) async fn ancestor(&self, old_oid: &str, new_oid: &str) -> Result<bool> {
        if !is_git_oid(old_oid) || !is_git_oid(new_oid) {
            return Err(not_allowed(
                "Publication ancestry needs full Git object IDs",
            ));
        }
        let result = self
            .run(&["merge-base", "--is-ancestor", old_oid, new_oid])
            .await?;
        match (result.quiescent, result.interrupted, result.exit_code) {
            (true, false, Some(0)) => Ok(true),
            (true, false, Some(1)) => Ok(false),
            _ => Err(unavailable("Git could not prove publication ancestry")),
        }
    }

    pub(crate) async fn tip(&self) -> Result<Option<String>> {
        let output = self
            .require_success(&["ls-remote", "--heads", "--refs", PRIVATE_REMOTE, MAIN])
            .await?;
        parse_remote_ref(&output, MAIN)
    }

    pub(crate) async fn reachability(&self, new_oid: &str, tip: &str) -> Result<(String, bool)> {
        if new_oid == tip {
            return Ok((tip.to_owned(), true));
        }
        let refspec = format!("+{MAIN}:{READBACK_REF}");
        self.require_success(&[
            "fetch",
            "--quiet",
            "--no-tags",
            "--no-write-fetch-head",
            "--no-recurse-submodules",
            PRIVATE_REMOTE,
            &refspec,
        ])
        .await?;
        let observed = read_private_ref(&self.view, READBACK_REF)?;
        let reachable = self.ancestor(new_oid, &observed).await?;
        Ok((observed, reachable))
    }

    pub(crate) async fn push(
        &mut self,
        old_oid: &str,
        new_oid: &str,
        lease: IntegrationLease,
        policy: Arc<SecretPolicy>,
    ) -> Result<PushReply> {
        if !is_git_oid(old_oid) || !is_git_oid(new_oid) || old_oid == new_oid {
            return Err(not_allowed(
                "Task publication requires distinct, full Git object IDs",
            ));
        }
        let expected = format!("--force-with-lease={MAIN}:{old_oid}");
        let refspec = format!("{new_oid}:{MAIN}");
        self.process.integration_sender = Some((lease, policy));
        let result = self
            .run(&[
                "push",
                "--porcelain",
                "--no-verify",
                "--no-recurse-submodules",
                &expected,
                PRIVATE_REMOTE,
                &refspec,
            ])
            .await;
        self.process.integration_sender = None;
        let result = result?;
        let lease_lost = result.quiescent
            && !result.interrupted
            && result.exit_code == Some(1)
            && std::str::from_utf8(&result.stdout).is_ok_and(|stdout| {
                stdout.lines().any(|line| {
                    let mut parts = line.split('\t');
                    parts.next() == Some("!")
                        && parts.next() == Some(refspec.as_str())
                        && matches!(
                            parts.next(),
                            Some(
                                "[rejected] (stale info)"
                                    | "[remote rejected] (incorrect old value provided)"
                            )
                        )
                })
            });
        Ok(if lease_lost {
            PushReply::LeaseLost
        } else {
            PushReply::Other
        })
    }

    pub(crate) fn local_endpoint(&self) -> bool {
        self.process.protocol == "file"
    }

    async fn require_success(&self, args: &[&str]) -> Result<Vec<u8>> {
        successful(self.run(args).await?)
    }

    async fn run(&self, args: &[&str]) -> Result<ProcessResult> {
        let args: Vec<_> = args.iter().copied().map(OsString::from).collect();
        run_transport_command(
            &self.process,
            &self.view,
            &args,
            operation_deadline(PUBLICATION_TIMEOUT_MS)?,
            self.shutdown.clone(),
        )
        .await
    }
}

fn successful(result: ProcessResult) -> Result<Vec<u8>> {
    if !result.quiescent || result.interrupted || result.exit_code != Some(0) {
        return Err(unavailable("Git publication observation did not complete"));
    }
    Ok(result.stdout)
}

fn missing_target() -> Error {
    Error::new(
        ErrorCode::Unavailable,
        "Task project has no approved origin publication endpoint",
    )
}

#[expect(
    clippy::disallowed_types,
    reason = "The publication port transfers its frozen Git command to the integration process owner."
)]
pub(super) async fn run_sender(
    command: Command,
    timeout: Duration,
    policy: Arc<SecretPolicy>,
    shutdown: watch::Receiver<bool>,
    lease: IntegrationLease,
) -> Result<ProcessResult> {
    let outcome = run_integration_process(command, timeout, policy, shutdown, lease).await;
    let capture = match outcome {
        ProcessOutcome::Completed(capture)
        | ProcessOutcome::Failed {
            reason: ProcessFailure::Exit,
            capture: Some(capture),
        } => capture,
        _ => return Err(unavailable("Git publication reply is unconfirmed")),
    };
    let quiescent = capture.custody_proven();
    Ok(ProcessResult {
        exit_code: capture.status.code(),
        stdout: capture.stdout,
        stderr_len: 0,
        quiescent,
        quiescence_class: None,
        interrupted: false,
    })
}
