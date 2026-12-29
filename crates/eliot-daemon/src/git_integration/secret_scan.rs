//! Frozen Git range and publication scans under the shared process runner.
use super::*;

const SECRET_SCANNER: &str = "betterleaks";
const MAX_SECRET_SCAN_CONFIG_BYTES: usize = 16 * 1024;
const PUBLICATION_SCAN_ARGS: [&str; 11] = [
    "stdin",
    "--silent",
    "--jsonl",
    "--output=-",
    "--no-color",
    "--redact=100",
    "--log-level=warn",
    "--exit-code=42",
    "--no-allow-signatures",
    "--analyze=false",
    "--validate=false",
];

pub(crate) struct PreparedSecretScan {
    pub(crate) key: SecretScanKey,
    scanner: PathBuf,
    scanner_digest: String,
    source: String,
    revision: String,
    environment: LocalProcessEnvironment,
    publication_text: Option<Vec<u8>>,
    files: Option<ScanFiles>,
}

// Hold both objects across handoffs so IDs cannot be recycled. Windows denies
// in-place writes but permits replacement. On Unix also compare the inode's
// change time (restoring mtime does not restore ctime).
struct ScanFiles {
    repository: fs::File,
    scanner: fs::File,
    #[cfg(unix)]
    stamp: (i64, i64, u64, std::time::SystemTime),
}

impl ScanFiles {
    fn open(root: &Path, scanner: &Path) -> Option<Self> {
        let mut directory = fs::File::options();
        let mut executable = fs::File::options();
        directory.read(true);
        executable.read(true);
        #[cfg(windows)]
        {
            use std::os::windows::fs::OpenOptionsExt;
            use windows_sys::Win32::Storage::FileSystem::{
                FILE_FLAG_BACKUP_SEMANTICS, FILE_SHARE_DELETE, FILE_SHARE_READ,
            };
            directory.custom_flags(FILE_FLAG_BACKUP_SEMANTICS);
            executable.share_mode(FILE_SHARE_READ | FILE_SHARE_DELETE);
        }
        let repository = directory.open(root).ok()?;
        let scanner = executable.open(scanner).ok()?;
        #[cfg(unix)]
        let stamp = {
            use std::os::unix::fs::MetadataExt;
            let stat = scanner.metadata().ok()?;
            // Do not infer a change token from a coarse timestamp.
            if stat.ctime_nsec() == 0 {
                return None;
            }
            (
                stat.ctime(),
                stat.ctime_nsec(),
                stat.len(),
                stat.modified().ok()?,
            )
        };
        Some(Self {
            repository,
            scanner,
            #[cfg(unix)]
            stamp,
        })
    }

    fn matches(&self, other: &Self) -> bool {
        #[cfg(unix)]
        if self.stamp != other.stamp {
            return false;
        }
        let same = |a: &fs::File, b: &fs::File| {
            eliot_plugin::file_identity(a)
                .is_ok_and(|id| eliot_plugin::file_identity(b).ok() == Some(id))
        };
        same(&self.repository, &other.repository) && same(&self.scanner, &other.scanner)
    }
}

impl PreparedSecretScan {
    pub(crate) fn receipt(_now: i64) -> Result<eliot_store::TaskCheckReceipt> {
        Ok(eliot_store::TaskCheckReceipt {
            job_id: ulid::Ulid::generate().to_string(),
            boot_id: boot_id()?,
            deadline_at: i64::MAX,
            cargo_cache_key: None,
            failure_series: None,
            cleanup_pending: false,
            armed: false,
            detached_worker: false,
            process: None,
            completed: None,
        })
    }

    pub(crate) fn check_owner(
        &self,
        launch: eliot_store::ScanLaunch,
        receipt: eliot_store::TaskCheckReceipt,
    ) -> CheckProcessOwner {
        CheckProcessOwner {
            launch: Arc::new(launch),
            key: Arc::new(self.key.clone()),
            receipt: Arc::new(receipt),
            publication: false,
        }
    }

    fn with_publication_text(mut self, text: Vec<u8>) -> Self {
        let publication_digest = sha256_hex(&text);
        let command_identity = format!(
            "{}\n{}\n{publication_digest}",
            self.key.command_digest,
            PUBLICATION_SCAN_ARGS.join("\n"),
        );
        self.key.command_digest = sha256_hex(command_identity.as_bytes());
        self.publication_text = Some(text);
        self
    }

    pub(crate) async fn run(
        &self,
        policy: Arc<SecretPolicy>,
        shutdown: watch::Receiver<bool>,
    ) -> eliot_store::SecretScanOutcome {
        self.run_with_custody(policy, shutdown, None)
            .await
            .unwrap_or(eliot_store::SecretScanOutcome::Unavailable)
    }

    /// Absent only when the launched scanner may still own a process.
    pub(crate) async fn run_with_custody(
        &self,
        policy: Arc<SecretPolicy>,
        shutdown: watch::Receiver<bool>,
        mut lease: Option<ProcessLease>,
    ) -> Option<eliot_store::SecretScanOutcome> {
        use eliot_store::SecretScanOutcome;
        if ensure_no_scan_ignore(Path::new(&self.source)).is_err() {
            return Some(SecretScanOutcome::Unavailable);
        }
        let mut command = self.environment.command(&self.scanner);
        command
            .current_dir(&self.source)
            .args(secret_scan_args(&self.revision));
        let output = crate::scripts::process::run_check_process(
            command,
            Vec::new(),
            policy.clone(),
            shutdown.clone(),
            lease.clone(),
            None,
        )
        .await;
        let mut outcome = settled_secret_scan_outcome(output, &policy, "Git range")?;
        if outcome == SecretScanOutcome::Passed
            && let Some(text) = &self.publication_text
        {
            let mut command = self.environment.command(&self.scanner);
            command
                .current_dir(&self.source)
                .args(PUBLICATION_SCAN_ARGS);
            // The first process has drained. Arm a fresh Job for the text
            // scan on the same CheckRun before handing stdin to the runner.
            if let Some(lease) = &mut lease {
                let ProcessLease::Check(CheckProcessLease { owner, .. }) = lease else {
                    return None;
                };
                owner.receipt = Arc::new(Self::receipt(crate::common::now_ms()).ok()?);
                owner.publication = true;
            }
            let output = crate::scripts::process::run_check_process(
                command,
                text.clone(),
                policy.clone(),
                shutdown,
                lease,
                None,
            )
            .await;
            outcome = settled_secret_scan_outcome(output, &policy, "publication text")?;
        }
        if outcome != SecretScanOutcome::Unavailable
            && executable_digest(&self.scanner, None)
                .await
                .is_ok_and(|digest| digest == self.scanner_digest)
            && ensure_no_scan_ignore(Path::new(&self.source)).is_ok()
        {
            Some(outcome)
        } else {
            Some(SecretScanOutcome::Unavailable)
        }
    }
}

fn settled_secret_scan_outcome(
    output: ProcessOutcome,
    policy: &SecretPolicy,
    source: &str,
) -> Option<eliot_store::SecretScanOutcome> {
    let closed = match &output {
        ProcessOutcome::Completed(capture) => capture.custody_proven(),
        ProcessOutcome::NotSpawned(_) | ProcessOutcome::ProgramUnrunnable(_) => true,
        ProcessOutcome::Failed {
            capture: Some(capture),
            ..
        } => capture.custody_proven(),
        ProcessOutcome::Failed {
            reason: ProcessFailure::InputLimit | ProcessFailure::InvalidTimeout,
            capture: None,
        } => true,
        ProcessOutcome::Failed { capture: None, .. } => false,
        ProcessOutcome::Unknown { quiescent, .. } => *quiescent,
    };
    closed.then(|| secret_scan_outcome(output, policy, source))
}

fn secret_scan_outcome(
    output: ProcessOutcome,
    policy: &SecretPolicy,
    source: &str,
) -> eliot_store::SecretScanOutcome {
    use eliot_store::SecretScanOutcome;
    // Even redacted scanner output can contain sensitive paths and rule text.
    match output {
        ProcessOutcome::Completed(capture)
            if capture.status.success()
                && capture.custody_proven()
                && capture.stderr.eof
                && !capture.stderr.read_error
                && !capture.stderr.truncated
                && capture.stderr.text.is_empty() =>
        {
            SecretScanOutcome::Passed
        }
        ProcessOutcome::Failed {
            reason: ProcessFailure::Exit | ProcessFailure::OutputLimit,
            capture: Some(capture),
        } if capture.custody_proven()
            && (capture.status.code() == Some(42) || !capture.stdout_complete) =>
        {
            // Exit 42 is authoritative even if the diagnostic cannot be decoded.
            // Never forward a match, context, description or raw scanner output.
            let location = capture.stdout.split(|b| *b == b'\n').find_map(|line| {
                let record: serde_json::Value = serde_json::from_slice(line).ok()?;
                let finding = &record["finding"];
                let rule = policy.redact_bounded(finding["rule_id"].as_str()?, 160);
                let location = &finding["location"];
                let line = location["start_line"].as_u64()?;
                // The publication scan receives the one-line title, a blank
                // separator, then the body. Report field-relative positions.
                let (path, line) = match location["path"].as_str() {
                    Some(path) if !path.is_empty() => (path.trim_end(), line),
                    _ if source == "publication text" && line >= 3 => ("PR body", line - 2),
                    _ if source == "publication text" => ("PR title", line),
                    _ => (source, line),
                };
                let path = policy.redact_bounded(path, 768);
                Some(format!("{path:?}:{line} ({rule:?})"))
            });
            // A bounded stream may contain a complete finding before it fills.
            // Such evidence can only refuse a scan, never authorize a send.
            if capture.status.code() != Some(42) && location.is_none() {
                return SecretScanOutcome::Unavailable;
            }
            let location = location.as_deref().unwrap_or(source);
            SecretScanOutcome::Finding(format!(
                "Betterleaks: {location}. Remove the match from the entire outgoing history or publication text before resubmitting. Rotate any exposed credential."
            ))
        }
        _ => SecretScanOutcome::Unavailable,
    }
}

pub(crate) async fn prepare_secret_scan(
    workspace: &str,
    base: &str,
    tree: &str,
    tip: &str,
) -> Result<PreparedSecretScan> {
    prepare_secret_scan_bound(workspace, None, base, tree, tip).await
}

pub(crate) async fn secret_scan_repository(
    workspace: &str,
    expected_common: Option<&str>,
) -> Result<String> {
    let (checkout, common_dir) = WorkspaceGit::new()?.repository_identity(workspace).await?;
    if let Some(expected) = expected_common
        && (eliot_core::workspace_path_key(&checkout) != eliot_core::workspace_path_key(workspace)
            || eliot_core::workspace_path_key(&common_dir)
                != eliot_core::workspace_path_key(expected))
    {
        return Err(Error::new(
            ErrorCode::IdentityChanged,
            "The live secret scan Workspace or its repository changed",
        ));
    }
    Ok(common_dir)
}

pub(crate) async fn prepare_secret_scan_bound(
    workspace: &str,
    expected_common: Option<&str>,
    base: &str,
    tree: &str,
    tip: &str,
) -> Result<PreparedSecretScan> {
    prepare_bound(workspace, expected_common, [base, tree, tip], None, None).await
}

impl PreparedSecretScan {
    /// An early admission hint only. Preparing the exact scan still
    /// captures and verifies its executable and configuration.
    pub(crate) fn require_executable() -> Result<()> {
        let environment = LocalProcessEnvironment::capture()?;
        scan_executable(&environment, SECRET_SCANNER).map(|_| ())
    }

    pub(crate) async fn for_publication(
        workspace: &str,
        common: &str,
        range: [&str; 3],
        text: Option<&str>,
        previous: Option<Self>,
    ) -> Result<Self> {
        prepare_bound(workspace, Some(common), range, text, previous).await
    }
}

async fn prepare_bound(
    workspace: &str,
    expected_common: Option<&str>,
    [base, tree, tip]: [&str; 3],
    text: Option<&str>,
    previous: Option<PreparedSecretScan>,
) -> Result<PreparedSecretScan> {
    if ![base, tree, tip].into_iter().all(is_git_oid) {
        return Err(unavailable("Secret scan requires full Git object IDs"));
    }
    let mut environment = LocalProcessEnvironment::capture()?;
    let common_dir = secret_scan_repository(workspace, expected_common).await?;
    let scanner = scan_executable(&environment, SECRET_SCANNER)?;
    let root = Path::new(&common_dir);
    ensure_no_scan_ignore(root)?;
    let source = git_path_argument(root)?;
    let git = GitProbe::new()?;
    if read_git_line(&git, root, &["rev-parse", "--is-shallow-repository"]).await? != "false" {
        return Err(unavailable(
            "Secret scan could not prove the complete frozen Git range",
        ));
    }
    let mut files = text.and_then(|_| ScanFiles::open(root, &scanner));
    // GitProbe disables replacement objects. The same full base therefore
    // selects the same self-contained rules blob (or embedded defaults).
    // The scanner's other inputs are the cleared, explicit environment and
    // the executable itself. Keep checking the mutable repository state.
    if let Some(scan) = previous
        && scan.key.base == base
        && scan.key.tree == tree
        && scan.key.tip == tip
        && scan.publication_text.as_deref() == text.map(str::as_bytes)
        && scan.source == source
        && scan.scanner == scanner
        && scan
            .files
            .as_ref()
            .zip(files.as_ref())
            .is_some_and(|(a, b)| a.matches(b))
    {
        let mut current = environment.clone();
        if let Some(rules) = scan.environment.get("BETTERLEAKS_CONFIG_TOML") {
            current.set("BETTERLEAKS_CONFIG_TOML", rules);
        }
        if current.digest() == scan.key.environment_digest {
            return Ok(scan);
        }
    }
    let pinned = files.as_ref().and_then(|f| f.scanner.try_clone().ok());
    if pinned.is_none() {
        files = None;
    }
    let scanner_digest = executable_digest(&scanner, pinned).await?;
    let live_tree = read_git_line(
        &git,
        root,
        &["rev-parse", "--verify", &format!("{tip}^{{tree}}")],
    )
    .await?;
    let live_base = read_git_line(
        &git,
        root,
        &["rev-parse", "--verify", &format!("{base}^{{commit}}")],
    )
    .await?;
    if live_tree != tree || live_base != base {
        return Err(unavailable(
            "Secret scan could not prove the complete frozen Git range",
        ));
    }
    if let Some(rules) = frozen_secret_scan_rules(&git, root, base).await? {
        environment.set("BETTERLEAKS_CONFIG_TOML", rules);
    }
    let (version, rules_digest) = tokio::try_join!(
        scanner_metadata(&environment, &scanner, &source, &["--version"]),
        scanner_metadata(&environment, &scanner, &source, &["config", "hash"]),
    )?;
    if !matches!(
        eliot_plugin::install::parse_cli_version(version.strip_prefix('v').unwrap_or(&version)),
        Some((2, _, _))
    ) || !version
        .bytes()
        .all(|byte| byte.is_ascii_alphanumeric() || b".-+".contains(&byte))
        || !eliot_core::is_lowercase_hex(&rules_digest, 64)
    {
        return Err(unavailable(
            "Betterleaks v2 version or effective configuration hash is unavailable",
        ));
    }
    if executable_digest(&scanner, None).await? != scanner_digest {
        return Err(unavailable(
            "Betterleaks executable changed during scan preparation",
        ));
    }
    let revision = format!("{base}..{tip}");
    let command_digest = sha256_hex(
        &serde_json::to_vec(&json!({
            "scanner": SECRET_SCANNER, "version": version, "executable_digest": scanner_digest,
            "argv": secret_scan_args(&revision),
        }))
        .map_err(|_| unavailable("Secret scan command identity is malformed"))?,
    );
    let scan = PreparedSecretScan {
        key: SecretScanKey {
            base: base.to_owned(),
            tree: tree.to_owned(),
            tip: tip.to_owned(),
            command_digest,
            environment_digest: environment.digest(),
            rules_digest,
        },
        scanner,
        scanner_digest,
        source,
        revision,
        environment,
        publication_text: None,
        files,
    };
    Ok(match text {
        Some(text) => scan.with_publication_text(text.as_bytes().to_vec()),
        None => scan,
    })
}

fn secret_scan_args(revision: &str) -> [&str; 16] {
    [
        "git",
        "--silent",
        "--jsonl",
        "--output=-",
        "--no-color",
        "--redact=100",
        "--log-level=warn",
        "--exit-code=42",
        "--no-allow-signatures",
        "--analyze=false",
        "--validate=false",
        "--platform=none",
        "--include=merges",
        "--revision",
        revision,
        ".",
    ]
}

fn ensure_no_scan_ignore(root: &Path) -> Result<()> {
    // The scanner's target is the Git directory rather than the checkout.
    // Its automatic ignore-file lookup must not add input to the frozen rules.
    match fs::symlink_metadata(root.join(".betterleaksignore")) {
        Err(error) if error.kind() == std::io::ErrorKind::NotFound => Ok(()),
        _ => Err(unavailable(
            "Secret scan found an unfrozen Betterleaks ignore file",
        )),
    }
}

async fn scanner_metadata(
    environment: &LocalProcessEnvironment,
    scanner: &Path,
    source: &str,
    args: &[&str],
) -> Result<String> {
    let mut command = environment.command(scanner);
    command.current_dir(source).args(args);
    let (_sender, shutdown) = watch::channel(false);
    let output = crate::scripts::process::run_check_process(
        command,
        Vec::new(),
        Arc::new(SecretPolicy::default()),
        shutdown,
        None,
        None,
    )
    .await;
    let ProcessOutcome::Completed(capture) = output else {
        return Err(unavailable("Betterleaks metadata probe failed"));
    };
    let value = std::str::from_utf8(&capture.stdout).ok().map(str::trim);
    match value {
        Some(value)
            if capture.status.success()
                && capture.custody_proven()
                && capture.stdout_complete
                && (1..=64).contains(&value.len()) =>
        {
            Ok(value.to_owned())
        }
        _ => Err(unavailable(
            "Betterleaks metadata probe returned an invalid result",
        )),
    }
}

fn scan_executable(environment: &LocalProcessEnvironment, name: &str) -> Result<PathBuf> {
    let basename = if cfg!(windows) {
        format!("{name}.exe")
    } else {
        name.to_owned()
    };
    let path = environment.get("PATH").unwrap_or_else(|| OsStr::new(""));
    std::env::split_paths(path)
        .filter(|directory| directory.is_absolute())
        .map(|directory| directory.join(&basename))
        .find(|candidate| candidate.is_file())
        .ok_or_else(|| unavailable(format!("{name} is unavailable on the daemon's PATH")))
}

async fn executable_digest(path: &Path, pinned: Option<fs::File>) -> Result<String> {
    use sha2::{Digest, Sha256};
    use std::io::Read;

    let path = path.to_owned();
    tokio::task::spawn_blocking(move || {
        let mut file = pinned
            .map_or_else(|| fs::File::open(path), Ok)
            .map_err(|_| unavailable("Secret scan executable is unreadable"))?;
        let mut hash = Sha256::new();
        let mut buffer = [0_u8; 8192];
        loop {
            let count = file
                .read(&mut buffer)
                .map_err(|_| unavailable("Secret scan executable is unreadable"))?;
            if count == 0 {
                return Ok(hash
                    .finalize()
                    .iter()
                    .map(|byte| format!("{byte:02x}"))
                    .collect());
            }
            hash.update(&buffer[..count]);
        }
    })
    .await
    .map_err(|_| unavailable("Secret scan executable read was interrupted"))?
}

async fn frozen_secret_scan_rules(
    git: &GitProbe,
    root: &Path,
    base: &str,
) -> Result<Option<String>> {
    for path in [".betterleaks.toml", ".gitleaks.toml"] {
        let entry = git
            .workspace_command(root, &["ls-tree", "-z", base, "--", path], None)
            .await?;
        if entry.code != 0 {
            return Err(unavailable(
                "Frozen Betterleaks configuration could not be read",
            ));
        }
        if !entry.stdout.is_empty() {
            return read_secret_scan_rules_blob(git, root, path, &entry.stdout)
                .await
                .map(Some);
        }
    }
    Ok(None)
}

async fn read_secret_scan_rules_blob(
    git: &GitProbe,
    root: &Path,
    path: &str,
    entry: &[u8],
) -> Result<String> {
    let entry = std::str::from_utf8(entry)
        .map_err(|_| unavailable("Frozen Betterleaks configuration entry is invalid"))?;
    let suffix = format!("\t{path}\0");
    let oid = entry
        .strip_suffix(suffix.as_str())
        .and_then(|entry| {
            entry
                .strip_prefix("100644 blob ")
                .or_else(|| entry.strip_prefix("100755 blob "))
        })
        .filter(|oid| is_git_oid(oid))
        .ok_or_else(|| unavailable("Frozen Betterleaks configuration must be a regular file"))?;
    let length = read_git_line(git, root, &["cat-file", "-s", oid])
        .await?
        .parse::<usize>()
        .ok()
        .filter(|size| *size <= MAX_SECRET_SCAN_CONFIG_BYTES)
        .ok_or_else(|| {
            unavailable("Frozen Betterleaks configuration exceeds the supported size")
        })?;
    let raw = git.workspace_blob(root, oid, length).await?;
    let rules = String::from_utf8(raw)
        .map_err(|_| unavailable("Frozen Betterleaks configuration must be UTF-8"))?;
    let parsed: toml::Table = toml::from_str(&rules)
        .map_err(|_| unavailable("Frozen Betterleaks configuration is invalid"))?;
    if rules.trim().is_empty()
        || rules.contains('\0')
        || parsed.iter().any(|(name, entry)| {
            name.eq_ignore_ascii_case("extend")
                && entry
                    .as_table()
                    .is_some_and(|table| table.keys().any(|key| key.eq_ignore_ascii_case("path")))
        })
    {
        return Err(unavailable(
            "Frozen Betterleaks configuration must provide self-contained rules",
        ));
    }
    Ok(rules)
}
