use super::*;

pub(crate) enum Merge<T> {
    Clean(T),
    Conflict(String),
}

impl PublicationGit {
    /// Rebuild one train member against the current parent. `step` supplies
    /// the publication lease and deterministic timestamp; candidate owns the
    /// reviewed source identity and object IDs.
    pub(crate) async fn rebuild_member(
        &mut self,
        step: &TaskIntegrationStep,
        candidate: &TaskPublicationCandidate,
        base: &str,
    ) -> Result<Merge<IntegrationRebuildInput>> {
        self.verify_candidate_input(candidate).await?;
        if candidate.base == base {
            // The reviewed range may contain multiple commits. Its final
            // tree is already exact; only the outgoing squash needs one parent.
            return Ok(Merge::Clean(IntegrationRebuildInput {
                base: candidate.base.clone(),
                tree: candidate.tree.clone(),
                commit: candidate.commit.clone(),
                original_patch: None,
                rebuilt_patch: None,
            }));
        }
        if !self.ancestor(&candidate.base, base).await? {
            return Err(not_allowed(
                "Origin main no longer descends from the checked base",
            ));
        }
        let tree = match self.merge_tree(candidate, base).await? {
            Merge::Clean(tree) => tree,
            Merge::Conflict(paths) => return Ok(Merge::Conflict(paths)),
        };
        let commit = self
            .commit_tree(&step.id, &tree, base, b"Prepare rebuilt Task candidate\n")
            .await?;
        let (original_patch, rebuilt_patch) = tokio::try_join!(
            self.patch_id(&candidate.base, &candidate.commit),
            self.patch_id(base, &commit),
        )?;
        Ok(Merge::Clean(IntegrationRebuildInput {
            base: base.to_owned(),
            tree,
            commit,
            original_patch,
            rebuilt_patch,
        }))
    }

    pub(crate) async fn merge_tree(
        &self,
        candidate: &TaskPublicationCandidate,
        base: &str,
    ) -> Result<Merge<String>> {
        let merge_base = format!("--merge-base={}", candidate.base);
        let result = self
            .run(&[
                "merge-tree",
                "--write-tree",
                "--name-only",
                "--no-messages",
                &merge_base,
                base,
                &candidate.commit,
            ])
            .await?;
        if result.quiescent && !result.interrupted && result.exit_code == Some(1) {
            // With --no-messages Git prints the tree, then one quoted path per line.
            let output = String::from_utf8_lossy(&result.stdout);
            let Some((tree, paths)) = output.split_once('\n') else {
                return Err(unavailable("Git conflict is missing its tree"));
            };
            if !is_git_oid(tree.trim_end()) {
                return Err(unavailable("Git conflict returned an invalid tree"));
            }
            return Ok(Merge::Conflict(
                paths.trim_end_matches(['\r', '\n']).to_owned(),
            ));
        }
        let tree = one_line(&successful(result)?)?;
        if !is_git_oid(&tree) {
            return Err(unavailable("Git rebuild returned an invalid tree"));
        }
        Ok(Merge::Clean(tree))
    }

    pub(crate) async fn squash_member(
        &mut self,
        step: &TaskIntegrationStep,
        candidate: &TaskPublicationCandidate,
        rebuilt: &IntegrationRebuildInput,
        prose: (TaskDefinition, Option<String>, Vec<String>),
        policy: &SecretPolicy,
    ) -> Result<(String, usize)> {
        if candidate.base == rebuilt.base {
            if candidate.commit != rebuilt.commit || candidate.tree != rebuilt.tree {
                return Err(not_allowed("Task member differs from its checked range"));
            }
        } else {
            self.verify_rebuild(rebuilt).await?;
        }
        let paths = self.changed_paths(&rebuilt.base, &rebuilt.commit).await?;
        let (definition, done, checks) = prose;
        let text = publication_text(
            &definition,
            done.as_deref(),
            &checks,
            &paths,
            policy,
            &candidate.author.task,
        );
        let trailers = format!(
            "Swarm-Task: {}\nSwarm-Gen: {}",
            candidate.author.task, candidate.author.r#gen
        );
        let message = format!("{}\n\n{}\n\n{}\n", text.title, text.description, trailers);
        let oid = self
            .commit_tree(&step.id, &rebuilt.tree, &rebuilt.base, message.as_bytes())
            .await?;
        // The trailers cost more than the PR heading and section separator.
        Ok((oid, message.len()))
    }

    pub(crate) async fn frozen_publication_text(
        &self,
        step: &TaskIntegrationStep,
    ) -> Result<TaskPublicationText> {
        let invalid = || not_allowed("Frozen Task commit has invalid publication text");
        let oid = step
            .new_oid
            .as_deref()
            .filter(|oid| is_git_oid(oid))
            .ok_or_else(invalid)?;
        let Some(count) = step.candidate.train_len() else {
            return self.frozen_member_text(oid, &step.candidate, None).await;
        };
        if count == 0 || oid != step.candidate.commit {
            return Err(invalid());
        }
        // Keep the screened checks and issue references with their own Task.
        // This same text goes to both the scanner and the journaled PR intent.
        let mut description = String::new();
        for (candidate, rebuilt) in step.candidate.train_members() {
            let message = self
                .frozen_member_text(&rebuilt.commit, candidate, Some(rebuilt))
                .await?;
            if count == 1 {
                return Ok(message);
            }
            if !description.is_empty() {
                description.push_str("\n\n");
            }
            description.push_str("## ");
            description.push_str(&message.title);
            description.push_str("\n\n");
            description.push_str(&message.description);
        }
        Ok(TaskPublicationText {
            title: format!("Merge train ({count} tasks)"),
            description,
        })
    }

    async fn frozen_member_text(
        &self,
        oid: &str,
        candidate: &TaskPublicationCandidate,
        rebuilt: Option<&IntegrationRebuildInput>,
    ) -> Result<TaskPublicationText> {
        let invalid = || not_allowed("Frozen Task commit has invalid publication text");
        if !is_git_oid(oid) {
            return Err(invalid());
        }
        let object = self.require_success(&["cat-file", "commit", oid]).await?;
        let object = std::str::from_utf8(&object).map_err(|_| invalid())?;
        let (headers, message) = object.split_once("\n\n").ok_or_else(invalid)?;
        if let Some(rebuilt) = rebuilt {
            let mut parents = headers
                .lines()
                .filter_map(|line| line.strip_prefix("parent "));
            if parents.next() != Some(&rebuilt.base)
                || parents.next().is_some()
                || headers
                    .lines()
                    .next()
                    .and_then(|line| line.strip_prefix("tree "))
                    != Some(&rebuilt.tree)
            {
                return Err(invalid());
            }
        }
        let task = &candidate.author.task;
        let generation = candidate.author.r#gen;
        let trailers = format!("\n\nSwarm-Task: {task}\nSwarm-Gen: {generation}\n");
        let text = message.strip_suffix(&trailers).ok_or_else(invalid)?;
        let (title, description) = text.split_once("\n\n").unwrap_or((text, ""));
        let legacy = description.is_empty() && title == format!("Integrate task {task}");
        if title.is_empty() || title.contains('\n') || (!legacy && description.is_empty()) {
            return Err(invalid());
        }
        Ok(TaskPublicationText {
            title: title.to_owned(),
            description: description.to_owned(),
        })
    }

    pub(crate) async fn verify_rebuild(&self, rebuilt: &IntegrationRebuildInput) -> Result<()> {
        if !is_git_oid(&rebuilt.base)
            || !is_git_oid(&rebuilt.tree)
            || !is_git_oid(&rebuilt.commit)
            || rebuilt.base == rebuilt.commit
            || self.commit_tree_oid(&rebuilt.commit).await? != rebuilt.tree
            || self.commit_parent_oid(&rebuilt.commit).await?.as_deref()
                != Some(rebuilt.base.as_str())
        {
            return Err(not_allowed(
                "Rebuilt Task member differs from its frozen input",
            ));
        }
        Ok(())
    }
}
