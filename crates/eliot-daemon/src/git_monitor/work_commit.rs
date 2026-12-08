use super::*;
use eliot_core::ErrorCode;
use eliot_store::{MissingWork, WorkCommitRequest};

impl GitProbe {
    pub(crate) fn check_work_commit_request(request: &WorkCommitRequest) -> Result<()> {
        if !is_git_oid(&request.commit)
            || !["refs/heads/", "refs/remotes/"]
                .iter()
                .any(|prefix| request.retained_ref.starts_with(prefix))
        {
            return Err(Error::new(
                ErrorCode::Invalid,
                "commit must be a full Git object ID and retained_ref a full branch ref",
            ));
        }
        Ok(())
    }

    pub(crate) async fn verify_work_commit(
        &self,
        work: &MissingWork,
        request: &WorkCommitRequest,
        common: &str,
    ) -> Result<String> {
        Self::check_work_commit_request(request)?;
        if Path::new(common) != Path::new(&work.common_dir) {
            return Err(Error::new(
                ErrorCode::SourceIntegrity,
                "repository identity differs from the removed worktree record",
            ));
        }
        let root = Path::new(common);
        let binding = GitBinding {
            git_dir: root,
            common_dir: root,
        };
        let deadline = Instant::now() + PROBE_TIME;
        let commit_selector = format!("{}^{{commit}}", request.commit);
        let commit = self
            .project_git_metadata(
                root,
                &[
                    "rev-parse",
                    "--verify",
                    "--end-of-options",
                    &commit_selector,
                ],
                Some(binding),
                deadline,
            )
            .await?;
        if commit.code != 0
            || !std::str::from_utf8(&commit.stdout)
                .is_ok_and(|oid| oid.trim().eq_ignore_ascii_case(&request.commit))
        {
            return Err(Error::new(
                ErrorCode::Unproven,
                "object ID does not name a commit",
            ));
        }
        // Retained refs, including remote-tracking refs, can move. Settlement records this tip.
        let tip = self
            .project_git_metadata(
                root,
                &["show-ref", "--verify", "--hash", &request.retained_ref],
                Some(binding),
                deadline,
            )
            .await?;
        let tip = std::str::from_utf8(&tip.stdout)
            .ok()
            .map(str::trim)
            .filter(|oid| tip.code == 0 && is_git_oid(oid))
            .ok_or_else(|| Error::new(ErrorCode::Unproven, "retained Git ref could not be read"))?;
        let ancestor = self
            .project_git_metadata(
                root,
                &["merge-base", "--is-ancestor", &request.commit, tip],
                Some(binding),
                deadline,
            )
            .await?;
        if ancestor.code != 0 {
            return Err(Error::new(
                ErrorCode::Unproven,
                "commit is not reachable from the retained ref",
            ));
        }
        if work.dirty.iter().any(|entry| entry.status == ".D")
            && (!is_git_oid(&work.head)
                || work.head.eq_ignore_ascii_case(&request.commit)
                || self
                    .project_git_metadata(
                        root,
                        &["merge-base", "--is-ancestor", &work.head, &request.commit],
                        Some(binding),
                        deadline,
                    )
                    .await?
                    .code
                    != 0)
        {
            return Err(Error::new(
                ErrorCode::Unproven,
                "deletion proof requires a commit strictly descended from the observed HEAD",
            ));
        }
        let overrides = self
            .safe_overrides_for(root, deadline, Some(binding))
            .await?;
        let mut args = vec!["ls-tree", "-z", "--full-tree", &request.commit, "--"];
        for entry in &work.dirty {
            git_path(&entry.path)?;
            args.push(&entry.path);
        }
        let tree = self
            .run_scoped(root, &args, &overrides, &[], deadline, Some(binding))
            .await?;
        if tree.code != 0 {
            return Err(unavailable("could not read commit paths"));
        }
        let entries = nul_records(&tree.stdout)?
            .into_iter()
            .map(|record| {
                record
                    .split_once('\t')
                    .map(|(object, path)| (path, object))
                    .ok_or_else(|| unavailable("invalid Git tree entry"))
            })
            .collect::<Result<BTreeMap<_, _>>>()?;
        let mut digest = Sha256::new();
        for entry in &work.dirty {
            hash_dirty_entry(&mut digest, entry);
            let object = entries.get(entry.path.as_str());
            if entry.status == ".D" {
                if object.is_some() {
                    return Err(content_mismatch());
                }
                hash_digest_part(&mut digest, b"missing");
                continue;
            }
            let oid = object
                .and_then(|meta| {
                    meta.strip_prefix("100644 blob ")
                        .or_else(|| meta.strip_prefix("100755 blob "))
                })
                .filter(|oid| is_git_oid(oid))
                .ok_or_else(content_mismatch)?;
            // Stream the blob through the digest in bounded memory: the
            // proof reproduces digests the fingerprint no longer caps.
            let command =
                self.build_command(root, &["cat-file", "blob", oid], &overrides, Some(binding))?;
            let (code, file) = Self::capture_git(command, &[], deadline, |stdout| async move {
                let mut reader = stdout;
                let mut file_hasher = Sha256::new();
                let mut chunk = vec![0_u8; DIGEST_CHUNK_BYTES];
                let mut len = 0_u64;
                loop {
                    let read = reader
                        .read(&mut chunk)
                        .await
                        .map_err(|_| unavailable("Git blob read failed"))?;
                    if read == 0 {
                        break;
                    }
                    file_hasher.update(&chunk[..read]);
                    len += read as u64;
                }
                Ok((len, file_hasher.finalize()))
            })
            .await?;
            if code != 0 {
                return Err(unavailable("could not read Git blob"));
            }
            hash_file_digest(&mut digest, file.0, file.1.as_slice());
        }
        if hex_digest(digest.finalize().as_slice()) != work.digest {
            return Err(content_mismatch());
        }
        Ok(tip.to_owned())
    }
}

fn content_mismatch() -> Error {
    Error::new(
        ErrorCode::Unproven,
        "commit does not reproduce the recorded dirty-content digest",
    )
}
