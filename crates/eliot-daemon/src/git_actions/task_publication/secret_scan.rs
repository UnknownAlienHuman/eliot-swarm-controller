use super::*;

fn scanner_error() -> Error {
    not_allowed(
        "Install or repair Betterleaks v2 on the daemon's PATH and check the project's rules before resuming publication.",
    )
}

impl PublicationGit {
    /// Exclude both remote histories: a checkpoint may already contain part
    /// of the branch, and the executor may have merged newer main.
    pub(crate) async fn scan_outgoing(
        &self,
        common_dir: &str,
        main: &str,
        range: Option<(&str, Option<&str>)>,
        text: Option<&TaskPublicationText>,
        policy: Arc<SecretPolicy>,
    ) -> Result<()> {
        let mut config = None;
        let rules = self
            .require_success(&[
                "ls-tree",
                "--name-only",
                main,
                "--",
                ".betterleaks.toml",
                ".gitleaks.toml",
            ])
            .await?;
        if let Some(path) = std::str::from_utf8(&rules)
            .map_err(|_| scanner_error())?
            .lines()
            .next()
        {
            let blob = self
                .require_success(&["cat-file", "blob", &format!("{main}:{path}")])
                .await
                .map_err(|_| scanner_error())?;
            config = Some(String::from_utf8(blob).map_err(|_| scanner_error())?);
        }
        let scan = async |source: &str, input: Vec<u8>| {
            let mut command = local_process_command("betterleaks").map_err(|_| scanner_error())?;
            if let Some(config) = &config {
                command.env("BETTERLEAKS_CONFIG_TOML", config);
            }
            command.current_dir(common_dir).arg(source).args([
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
            ]);
            if source == "git" {
                command.args([
                    "--platform=none",
                    "--include=merges,commit-messages",
                    "--commit-list-file=-",
                    ".",
                ]);
            }
            match run_check_process(
                command,
                input,
                policy.clone(),
                self.shutdown.clone(),
                None,
                None,
            )
            .await
            {
                ProcessOutcome::Completed(capture) if capture.stderr.text.is_empty() => Ok(()),
                ProcessOutcome::Failed {
                    capture: Some(capture),
                    ..
                } if capture.status.code() == Some(42) || !capture.stdout_complete => {
                    let location = capture
                        .stdout
                        .split(|b| *b == b'\n')
                        .find_map(|line| finding_location(line, source, &policy))
                        .ok_or_else(scanner_error)?;
                    Err(Error::new(
                        ErrorCode::SecretInPayload,
                        format!(
                            "Betterleaks: {location}. Remove the match from the outgoing history or publication text and resubmit."
                        ),
                    ))
                }
                _ => Err(scanner_error()),
            }
        };
        if let Some((tip, old)) = range {
            let mut args = vec!["rev-list", tip, "--not", main];
            if let Some(old) = old
                && self.has_commit(old).await?
            {
                args.push(old);
            }
            scan("git", self.require_success(&args).await?).await?;
        }
        if let Some(text) = text {
            let rendered = format!("{}\n\n{}", text.title, text.description);
            let sensitive = policy.contains_sensitive_output(&rendered);
            scan("stdin", rendered.into_bytes()).await?;
            if sensitive {
                return Err(Error::new(
                    ErrorCode::SecretInPayload,
                    "Remove the credential from the publication text and resubmit.",
                ));
            }
        }
        Ok(())
    }
}

// Never forward scanner output, even with redaction enabled.
fn finding_location(record: &[u8], source: &str, policy: &SecretPolicy) -> Option<String> {
    let record: serde_json::Value = serde_json::from_slice(record).ok()?;
    let finding = &record["finding"];
    let rule = policy.redact_bounded(finding["rule_id"].as_str()?, 160);
    let loc = &finding["location"];
    let line = loc["start_line"].as_u64()?;
    let (path, line) = match loc["path"].as_str() {
        Some(path) if !path.is_empty() => (path.trim_end(), line),
        _ if source == "git" => ("commit message", line),
        _ if line >= 3 => ("PR body", line - 2),
        _ => ("PR title", line),
    };
    let path = policy.redact_bounded(path, 768);
    Some(format!("{path:?}:{line} ({rule:?})"))
}
