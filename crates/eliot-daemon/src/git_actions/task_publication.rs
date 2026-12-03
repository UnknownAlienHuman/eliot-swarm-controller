//! Git transport for journaled Task publication.

use super::*;
use crate::git_integration::IntegrationLease;
use crate::scripts::process::{
    LocalProcessEnvironment, ProcessFailure, ProcessOutcome, run_integration_process,
};
use eliot_core::SecretPolicy;
use eliot_store::{IntegrationRebuildInput, TaskIntegrationStep};
use std::sync::Arc;

const MAIN: &str = "refs/heads/main";
const READBACK_REF: &str = "refs/eliot/readback/main";
const PUBLICATION_TIMEOUT_MS: i64 = 60_000;
pub(crate) const WORKSPACE_BASE_FAILURE: &str = "task.workspace.remote_base";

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
    let endpoint = origin_endpoint(registration).ok_or_else(missing_target)?;
    validate_approved_endpoint(endpoint)
        .map_err(|error| error.with_where("publication.target.configuration"))?;
    let credential_helper = match git.credential_helper {
        Some(GitCredentialHelper::Manager) => Some(
            resolve_publication_helper(&registration.checkout, &registration.repo_common_dir)
                .await
                .map_err(|error| error.with_where("publication.target.helper"))?,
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

pub(crate) fn origin_endpoint(registration: &ProjectRegistrationView) -> Option<&String> {
    registration
        .git
        .as_ref()?
        .publication
        .as_ref()?
        .remotes
        .get("origin")
}

/// Fetch the approved publication base into the registered repository's object
/// database. The private ref belongs only to this observation.
pub(crate) async fn fetch_workspace_base(
    root: &Path,
    registration: &ProjectRegistrationView,
    local_oid: &str,
    shutdown: watch::Receiver<bool>,
) -> Result<String> {
    // The repository's existing OID selects the object format for the transport.
    // The Workspace base comes from the private fetch readback.
    let transport = freeze(registration, local_oid).await?;
    let deadline = operation_deadline(transport.timeout_ms)?;
    let id = Ulid::generate().to_string();
    let git = match PublicationGit::open_transport(root, &id, &transport, deadline, shutdown).await
    {
        Ok(git) => git,
        Err(error) => {
            if error.code != ErrorCode::Unknown {
                cleanup(root, &id);
            }
            return Err(error);
        }
    };
    let (tip, quiescent) = git.fetch_tip_until(deadline).await;
    if quiescent {
        cleanup(root, &id);
    }
    tip.map_err(|error| {
        error.with_message("Swarm could not fetch the Project's approved origin/main")
    })
}

pub(crate) struct PublicationGit {
    process: GitProcessContext,
    view: PathBuf,
    shutdown: watch::Receiver<bool>,
}

#[derive(PartialEq, Eq)]
pub(crate) enum PushReply {
    LeaseLost,
    AccessDenied,
    Other,
}

impl PublicationGit {
    pub(crate) async fn open(
        root: &Path,
        step: &TaskIntegrationStep,
        shutdown: watch::Receiver<bool>,
    ) -> Result<Self> {
        let frozen = &step.transport;
        if frozen.source_ref != MAIN || frozen.advertised_oid != step.candidate.base {
            return Err(not_allowed(
                "Task publication target differs from its frozen input",
            ));
        }
        let deadline = operation_deadline(frozen.timeout_ms)?;
        Self::open_transport(root, &step.id, frozen, deadline, shutdown).await
    }

    async fn open_transport(
        root: &Path,
        id: &str,
        frozen: &FrozenGitFetch,
        deadline: Instant,
        shutdown: watch::Receiver<bool>,
    ) -> Result<Self> {
        frozen.validate()?;
        validate_approved_endpoint(&frozen.endpoint)?;
        let git = GitProbe::new()?;
        let repo = repository_binding(&frozen.canonical_checkout, &frozen.common_dir).await?;
        verify_helper_receipt(&git, &repo, frozen.credential_helper.as_ref())
            .await
            .map_err(|error| error.with_where("publication.target.helper"))?;
        if verify_transport_view(root, id, frozen).is_err() {
            ensure_transport_view(root, id, &git, &repo, frozen, deadline, shutdown.clone())
                .await?;
        }
        let view = private_view_path(root, id)?;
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
        self.verify_candidate(step).await?;
        let candidate = &step.candidate;
        let task = &candidate.author.task;
        let message = format!(
            "Integrate task {task}\n\nSwarm-Task: {task}\nSwarm-Gen: {}\n",
            candidate.author.r#gen
        );
        self.commit_tree(
            &step.id,
            &candidate.tree,
            &candidate.base,
            message.as_bytes(),
        )
        .await
    }

    pub(crate) async fn rebuild(
        &mut self,
        step: &TaskIntegrationStep,
        base: &str,
    ) -> Result<Option<IntegrationRebuildInput>> {
        self.verify_candidate(step).await?;
        let candidate = &step.candidate;
        if !self.ancestor(&candidate.base, base).await? {
            return Err(not_allowed(
                "Origin main no longer descends from the checked base",
            ));
        }
        let merge_base = format!("--merge-base={}", candidate.base);
        let result = self
            .run(&[
                "merge-tree",
                "--write-tree",
                "--no-messages",
                &merge_base,
                base,
                &candidate.commit,
            ])
            .await?;
        if result.quiescent && !result.interrupted && result.exit_code == Some(1) {
            return Ok(None);
        }
        let tree = one_line(&successful(result)?)?;
        if !is_git_oid(&tree) {
            return Err(unavailable("Git rebuild returned an invalid tree"));
        }
        let commit = self
            .commit_tree(&step.id, &tree, base, b"Prepare rebuilt Task candidate\n")
            .await?;
        let (original_patch, rebuilt_patch) = tokio::try_join!(
            self.patch_id(&candidate.base, &candidate.commit),
            self.patch_id(base, &commit),
        )?;
        Ok(Some(IntegrationRebuildInput {
            base: base.to_owned(),
            tree,
            commit,
            original_patch,
            rebuilt_patch,
        }))
    }

    pub(crate) async fn rebuilt_paths(
        &self,
        input: &IntegrationRebuildInput,
    ) -> Result<Vec<String>> {
        self.changed_paths(&input.base, &input.commit).await
    }

    pub(crate) async fn changed_paths(&self, base: &str, commit: &str) -> Result<Vec<String>> {
        let output = self
            .require_success(&[
                "diff",
                "--name-only",
                "-z",
                "--no-renames",
                "--no-ext-diff",
                "--no-textconv",
                base,
                commit,
                "--",
            ])
            .await?;
        let paths = std::str::from_utf8(&output)
            .map_err(|_| not_allowed("Rebuilt paths are not valid UTF-8"))?;
        if paths.is_empty() {
            return Ok(Vec::new());
        }
        let paths = paths
            .strip_suffix('\0')
            .ok_or_else(|| unavailable("Rebuilt path listing is incomplete"))?;
        Ok(paths.split('\0').map(str::to_owned).collect())
    }

    pub(crate) async fn prepare_check_checkout(
        &self,
        input: &IntegrationRebuildInput,
    ) -> Result<PublicationGit> {
        if ![&input.base, &input.tree, &input.commit]
            .into_iter()
            .all(|oid| is_git_oid(oid))
        {
            return Err(not_allowed("Rebuild checkout requires full Git object IDs"));
        }
        let view = self.view.join(format!("check-{}", Ulid::generate()));
        create_private_directory_new(&view)?;
        let mut checkout = Self {
            view,
            shutdown: self.shutdown.clone(),
            process: GitProcessContext {
                toolchain: GitToolchain {
                    program: self.process.toolchain.program.clone(),
                    exec_path: self.process.toolchain.exec_path.clone(),
                },
                environment: self.process.environment.clone(),
                helper: None,
                protocol: "file".to_owned(),
                binding: None,
                integration_sender: None,
                commit_date: None,
            },
        };
        let dir = checkout.view.join(".git");
        // Git's ordinary mkdir inherits access. The alternates writer
        // requires a directory created with Eliot's private ACL/mode.
        for path in [dir.clone(), dir.join("objects"), dir.join("objects/info")] {
            create_private_directory_new(&path)?;
        }
        let template = format!(
            "--template={}",
            git_path_argument(&checkout.process.environment.template)?
        );
        let object_format = if input.commit.len() == 64 {
            "--object-format=sha256"
        } else {
            "--object-format=sha1"
        };
        checkout
            .require_success(&["init", "--quiet", &template, object_format])
            .await?;
        let objects = self
            .process
            .binding
            .as_ref()
            .and_then(|binding| binding.object_directory.as_deref())
            .ok_or_else(|| unavailable("Task publication object store is unavailable"))?;
        let alternate = git_path_argument(objects)?;
        if alternate.contains(['\r', '\n']) {
            return Err(not_allowed(
                "Git object store path contains an invalid delimiter",
            ));
        }
        write_private_file_new(
            &dir.join("objects/info/alternates"),
            format!("{alternate}\n").as_bytes(),
        )?;
        checkout.process.binding = Some(GitProcessBinding {
            git_dir: dir.clone(),
            common_dir: dir,
            work_tree: Some(checkout.view.clone()),
            object_directory: None,
        });
        checkout
            .require_success(&[
                "checkout",
                "--quiet",
                "--detach",
                "--no-recurse-submodules",
                &input.commit,
            ])
            .await?;
        checkout.verify_check_checkout(input).await?;
        Ok(checkout)
    }

    pub(crate) fn check_process_environment(&self) -> Result<LocalProcessEnvironment> {
        let mut environment = LocalProcessEnvironment::capture()?;
        environment.set(
            "GIT_CONFIG_GLOBAL",
            git_path_argument(&self.process.environment.global_config)?,
        );
        environment.set("GIT_CONFIG_NOSYSTEM", "1");
        environment.set("GIT_ATTR_NOSYSTEM", "1");
        Ok(environment)
    }

    pub(crate) fn check_worktree(&self) -> Result<String> {
        git_path_argument(&self.view)
    }

    pub(crate) async fn verify_check_checkout(
        &self,
        input: &IntegrationRebuildInput,
    ) -> Result<()> {
        ensure_no_reparse_path(&self.view)?;
        ensure_no_reparse_path(&self.view.join(".git"))?;
        let verified = self
            .require_success(&["rev-parse", "HEAD", "HEAD^{tree}"])
            .await?;
        let expected = format!("{}\n{}", input.commit, input.tree);
        if std::str::from_utf8(&verified).ok().map(str::trim_end) != Some(expected.as_str())
            || !self
                .require_success(&["status", "--porcelain", "-z", "--untracked-files=no"])
                .await?
                .is_empty()
        {
            return Err(not_allowed(
                "Rebuild check workspace differs from its frozen input",
            ));
        }
        Ok(())
    }

    async fn patch_id(&self, base: &str, commit: &str) -> Result<Option<String>> {
        let diff = self
            .require_success(&[
                "diff",
                "-U0",
                "--binary",
                "--no-renames",
                "--no-ext-diff",
                "--no-textconv",
                base,
                commit,
                "--",
            ])
            .await?;
        if diff.is_empty() {
            return Ok(None);
        }
        let args = [OsString::from("patch-id"), OsString::from("--stable")];
        let output = successful(
            run_repository_command(
                &self.process,
                &self.view,
                &args,
                &diff,
                operation_deadline(PUBLICATION_TIMEOUT_MS)?,
                self.shutdown.clone(),
            )
            .await?,
        )?;
        let line = one_line(&output)?;
        let (patch, source) = line
            .split_once(' ')
            .filter(|(patch, source)| is_git_oid(patch) && is_git_oid(source))
            .ok_or_else(|| unavailable("Git could not identify the complete candidate patch"))?;
        if source.bytes().any(|byte| byte != b'0') {
            return Err(unavailable(
                "Git returned a patch ID for an unexpected input",
            ));
        }
        Ok(Some(patch.to_owned()))
    }

    async fn verify_candidate(&self, step: &TaskIntegrationStep) -> Result<()> {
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
        Ok(())
    }

    async fn commit_tree(
        &mut self,
        id: &str,
        tree: &str,
        base: &str,
        message: &[u8],
    ) -> Result<String> {
        let id =
            Ulid::from_string(id).map_err(|_| not_allowed("Task squash identity is invalid"))?;
        self.process.commit_date = Some(format!("@{} +0000", id.timestamp_ms() / 1_000));
        let args = [
            "-c",
            "user.name=Eliot Swarm",
            "-c",
            "user.email=eliot@localhost",
            "commit-tree",
            tree,
            "-p",
            base,
            "-F",
            "-",
        ]
        .map(OsString::from);
        let result = run_repository_command(
            &self.process,
            &self.view,
            &args,
            message,
            operation_deadline(PUBLICATION_TIMEOUT_MS)?,
            self.shutdown.clone(),
        )
        .await?;
        let oid = one_line(&successful(result)?)?;
        if !is_git_oid(&oid) || oid == base {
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

    pub(crate) async fn qualify_target(&self) -> Result<String> {
        self.tip().await?.ok_or_else(|| {
            Error::new(
                ErrorCode::NotFound,
                "The approved Git endpoint does not advertise refs/heads/main",
            )
            .with_where("publication.target.ref")
        })
    }

    pub(crate) async fn reachability(&self, new_oid: &str, tip: &str) -> Result<(String, bool)> {
        if new_oid == tip {
            return Ok((tip.to_owned(), true));
        }
        let observed = self.fetch_tip().await?;
        let reachable = self.ancestor(new_oid, &observed).await?;
        Ok((observed, reachable))
    }

    pub(crate) async fn fetch_tip(&self) -> Result<String> {
        self.fetch_tip_until(operation_deadline(PUBLICATION_TIMEOUT_MS)?)
            .await
            .0
    }

    async fn fetch_tip_until(&self, deadline: Instant) -> (Result<String>, bool) {
        let refspec = format!("+{MAIN}:{READBACK_REF}");
        let fetched = self
            .run_until(
                &[
                    "fetch",
                    "--quiet",
                    "--no-tags",
                    "--no-write-fetch-head",
                    "--no-recurse-submodules",
                    PRIVATE_REMOTE,
                    &refspec,
                ],
                deadline,
            )
            .await;
        let quiescent = fetched.as_ref().is_ok_and(|result| result.quiescent);
        let tip = fetched
            .and_then(successful)
            .and_then(|_| read_private_ref(&self.view, READBACK_REF));
        (tip, quiescent)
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
        } else if result.quiescent && !result.interrupted && result.access_denied {
            PushReply::AccessDenied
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
        self.run_until(args, operation_deadline(PUBLICATION_TIMEOUT_MS)?)
            .await
    }

    async fn run_until(&self, args: &[&str], deadline: Instant) -> Result<ProcessResult> {
        let args: Vec<_> = args.iter().copied().map(OsString::from).collect();
        run_transport_command(
            &self.process,
            &self.view,
            &args,
            deadline,
            self.shutdown.clone(),
        )
        .await
    }
}

fn successful(result: ProcessResult) -> Result<Vec<u8>> {
    if result.quiescent
        && !result.interrupted
        && result.exit_code != Some(0)
        && result.access_denied
    {
        return Err(Error::new(
            ErrorCode::AuthenticationFailed,
            "Git reported a credential or access refusal",
        ));
    }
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
    .with_where("publication.target.configuration")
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
        access_denied: git_access_denied(capture.stderr.text.as_bytes()),
        quiescent,
        quiescence_class: None,
        interrupted: false,
    })
}
