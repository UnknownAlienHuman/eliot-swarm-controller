//! In-memory checkpoint hints owned by the Task publication loop. Ref
//! events are not evidence of a Task, Git scope, or send authority.
use std::{
    collections::{BTreeSet, HashMap, HashSet},
    path::Path,
    sync::Arc,
};

use eliot_core::{Error, ErrorCode, Result, workspace_path_key};
use eliot_store::TaskCheckpointWatch;

use super::checkpoint_ref_watch::{RefHint, RefInbox, ref_hint, watch_checkpoint_refs};

#[derive(Default)]
pub(super) struct CheckpointWatches {
    inbox: Arc<RefInbox>,
    epoch: u64,
    task_repos: HashMap<String, String>,
    repos: HashMap<String, RepoWatch>,
    ready: BTreeSet<String>,
}

#[derive(Default)]
struct RepoWatch {
    epoch: u64,
    tasks: HashMap<String, TaskCheckpointWatch>,
    ref_tasks: HashMap<String, String>,
    dirty: BTreeSet<String>,
    waiting: BTreeSet<String>,
    native: Option<notify::RecommendedWatcher>,
}

impl CheckpointWatches {
    pub(super) fn inbox(&self) -> Arc<RefInbox> {
        Arc::clone(&self.inbox)
    }

    /// Replace one exact Task hint after rereading that committed authority.
    pub(super) fn refresh(
        &mut self,
        task: &str,
        binding: Option<TaskCheckpointWatch>,
        explicit_repair: bool,
    ) -> Result<()> {
        let next_repo = binding.as_ref().map(|watch| watch.common_dir.as_str());
        let prior = self.task_repos.get(task).map(String::as_str);
        if let Some(repo) = prior
            && next_repo == Some(repo)
            && self.repos[repo].tasks.get(task) == binding.as_ref()
        {
            if let Some(watch) = self.repos.get_mut(repo)
                && (watch.waiting.remove(task) || explicit_repair)
            {
                if watch.native.is_none() {
                    let repo = repo.to_owned();
                    return self.bind(&repo);
                }
                watch.dirty.insert(task.to_owned());
                self.ready.insert(repo.to_owned());
            }
            return Ok(());
        }

        let mut affected = BTreeSet::new();
        if let Some(repo) = self.task_repos.remove(task) {
            self.repos
                .entry(repo.clone())
                .or_default()
                .tasks
                .remove(task);
            affected.insert(repo);
        }
        if let Some(binding) = binding {
            let repo = binding.common_dir.clone();
            self.task_repos.insert(task.to_owned(), repo.clone());
            self.repos
                .entry(repo.clone())
                .or_default()
                .tasks
                .insert(task.to_owned(), binding);
            affected.insert(repo);
        }
        let mut error = None;
        for repo in affected {
            if let Err(cause) = self.bind(&repo) {
                error.get_or_insert(cause);
            }
        }
        error.map_or(Ok(()), Err)
    }

    pub(super) fn recover(&mut self, bindings: Vec<TaskCheckpointWatch>) -> Vec<(String, Error)> {
        let mut current = HashMap::<String, HashMap<String, TaskCheckpointWatch>>::new();
        self.task_repos.clear();
        for watch in bindings {
            let task = watch.runtime.task.clone();
            let repo = watch.common_dir.clone();
            self.task_repos.insert(task.clone(), repo.clone());
            current.entry(repo).or_default().insert(task, watch);
        }
        let repositories = self
            .repos
            .keys()
            .chain(current.keys())
            .cloned()
            .collect::<BTreeSet<_>>();
        let mut failures = Vec::new();
        for repository in repositories {
            self.repos.entry(repository.clone()).or_default().tasks =
                current.remove(&repository).unwrap_or_default();
            // A Bus gap can hide membership/topology changes. Reinstall,
            // then reread only currently admitted refs of this repository.
            if let Err(error) = self.bind(&repository) {
                failures.push((repository, error));
            }
        }
        failures
    }

    fn bind(&mut self, repository: &str) -> Result<()> {
        self.ready.remove(repository);
        let Some(repo) = self.repos.get_mut(repository) else {
            return Ok(());
        };
        self.inbox.close(repository, repo.epoch);
        repo.native.take();
        if repo.tasks.is_empty() {
            self.repos.remove(repository);
            return Ok(());
        }
        self.epoch = self.epoch.checked_add(1).ok_or_else(|| {
            Error::new(
                ErrorCode::SourceIntegrity,
                "Checkpoint watch epoch exhausted",
            )
        })?;
        repo.epoch = self.epoch;
        repo.dirty.clear();
        repo.waiting.retain(|task| repo.tasks.contains_key(task));
        repo.ref_tasks.clear();
        let root = Path::new(repository);
        for (task, watch) in &repo.tasks {
            let path = root.join(&watch.head_ref);
            let key = path.to_str().ok_or_else(|| {
                Error::new(ErrorCode::SourceIntegrity, "Checkpoint ref is not UTF-8")
            })?;
            if repo
                .ref_tasks
                .insert(workspace_path_key(key).into_owned(), task.clone())
                .is_some()
            {
                return Err(Error::new(
                    ErrorCode::SourceIntegrity,
                    "Checkpoint watch found duplicate ref binding",
                ));
            }
        }
        // Activate the epoch before registration: callbacks may arrive
        // synchronously while the native subscriptions are being installed.
        self.inbox.open(repository, repo.epoch);
        let inbox = Arc::clone(&self.inbox);
        let callback_repo = repository.to_owned();
        let callback_root = root.to_path_buf();
        let epoch = repo.epoch;
        let owned = repo.ref_tasks.keys().cloned().collect::<HashSet<_>>();
        match watch_checkpoint_refs(root, move |event| {
            inbox.push(
                &callback_repo,
                epoch,
                ref_hint(&callback_root, &owned, event.as_ref()),
            );
        }) {
            Ok(native) => {
                repo.native = Some(native);
                repo.dirty.extend(repo.tasks.keys().cloned());
                self.ready.insert(repository.to_owned());
                Ok(())
            }
            Err(error) => {
                self.inbox.close(repository, epoch);
                Err(error)
            }
        }
    }

    /// Apply only the addressed repository callbacks. Membership may have
    /// changed while a previous batch was retained by the owner.
    pub(super) fn collect(&mut self) -> Vec<(String, Error)> {
        let mut failures = Vec::new();
        for (repository, (epoch, hint)) in self.inbox.take() {
            let Some(repo) = self.repos.get_mut(&repository) else {
                continue;
            };
            if repo.epoch != epoch || repo.native.is_none() {
                continue;
            }
            match hint {
                RefHint::Rebind => {
                    if let Err(error) = self.bind(&repository) {
                        failures.push((repository, error));
                        continue;
                    }
                }
                RefHint::Exact(refs) => {
                    for key in refs {
                        if let Some(task) = repo.ref_tasks.get(&key) {
                            repo.dirty.insert(task.clone());
                        }
                    }
                }
                RefHint::ReadOwned => repo.dirty.extend(repo.tasks.keys().cloned()),
                RefHint::Ignore => continue,
            }
            if self
                .repos
                .get(&repository)
                .is_some_and(|repo| !repo.dirty.is_empty())
            {
                self.ready.insert(repository);
            }
        }
        failures
    }

    pub(super) fn retry(&mut self, binding: &TaskCheckpointWatch) {
        let repository = &binding.common_dir;
        let Some(repo) = self.repos.get_mut(repository) else {
            return;
        };
        let task = &binding.runtime.task;
        if repo.native.is_some() && repo.tasks.get(task) == Some(binding) {
            repo.dirty.insert(task.clone());
            self.ready.insert(repository.clone());
        }
    }

    /// Keep a failed read tied to this exact binding without a timer. A
    /// new ref event, Task transition or binding therefore has to wake it.
    pub(super) fn park(&mut self, binding: &TaskCheckpointWatch) {
        let Some(repo) = self.repos.get_mut(&binding.common_dir) else {
            return;
        };
        let task = &binding.runtime.task;
        if repo.tasks.get(task) == Some(binding) {
            repo.waiting.insert(task.clone());
        }
    }

    pub(super) fn next(&mut self, blocked: impl Fn(&str) -> bool) -> Option<TaskCheckpointWatch> {
        let repository = self.ready.iter().find(|repo| !blocked(repo))?.clone();
        let repo = self.repos.get_mut(&repository)?;
        let task = repo.dirty.pop_first();
        if repo.dirty.is_empty() {
            self.ready.remove(&repository);
        }
        let task = task?;
        repo.waiting.remove(&task);
        // The returned watch carries the original literal ref. Only the
        // map key was case-folded for matching Windows event paths.
        repo.tasks.get(&task).cloned()
    }
}
