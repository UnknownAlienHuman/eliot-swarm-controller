//! Folder trigger intake keeps the Stage 4 stable-file and dedupe contract.
//! Store records the selected brief with the admitted Task transaction.

use super::Router;
use eliot_core::api::{TaskCreateRequest, TaskDefinition};
use eliot_core::limits::MAX_EVENT_BYTES;
use eliot_core::{Error, ErrorCode, Result};
use eliot_plugin::sync::LockExt;
use eliot_store::ProjectionReaders;
use std::{
    collections::{HashMap, HashSet},
    fs::{self, File, Metadata, OpenOptions},
    io::{ErrorKind, Read},
    path::{Path, PathBuf},
    sync::{Arc, Mutex},
    time::{Duration, Instant, SystemTime},
};

const READY_DIRECTORY: &str = ".ready";
pub(crate) const EMPTY_FOLDER: &str = "assignment.folder.empty";

/// Resolve one accepted folder trigger to an immutable ordinary Task request.
/// Store admission records the trigger firing and folder source receipt together.
pub(crate) async fn prepare_trigger_task_source(
    router: &Router,
    folder: &eliot_core::api::TriggerFolderSource,
    template: &TaskDefinition,
    include: Option<&str>,
) -> Result<eliot_store::FolderTaskInput> {
    let queue = router
        .inner
        .assignment_observations
        .lock_recover()
        .queues
        .entry(folder.key.clone())
        .or_default()
        .clone();
    let readers = Arc::clone(&router.inner.projection_readers);
    let source = folder.clone();
    let include = include.map(str::to_owned);
    // Only this folder's observations are serialized. Neither a walk nor a
    // stable-file read holds a Store snapshot or runs on a Tokio worker.
    let mut queue = queue.lock_owned().await;
    let (brief, text) = tokio::task::spawn_blocking(move || {
        if let Some(name) = include.as_deref()
            && readers
                .read(|store| store.folder_task_id(&source.key, name))?
                .is_some()
        {
            return Ok((name.to_owned(), None));
        }
        let (name, text) = select_brief(
            &mut queue,
            &readers,
            &source.key,
            &source.path,
            include.as_deref(),
        )?;
        Ok::<_, Error>((name, Some(text)))
    })
    .await
    .map_err(|_| Error::new(ErrorCode::Internal, "folder discovery worker failed"))??;
    let Some(text) = text else {
        return Ok(eliot_store::FolderTaskInput {
            assignment_key: folder.key.clone(),
            brief,
            task: None,
            project_id: template.project_id.clone(),
            project_revision: 0,
            workflow_revision: 0,
        });
    };
    let mut definition = template.clone();
    definition.source_request = text;
    let project = router
        .verify_folder_task_project(&definition.project_id)
        .await?;
    let workflow_revision = router
        .folder_task_workflow_revision(&definition.checks)
        .await?;
    let request = TaskCreateRequest {
        id: ulid::Ulid::generate().to_string(),
        definition,
    };
    Ok(eliot_store::FolderTaskInput {
        assignment_key: folder.key.clone(),
        brief,
        task: Some(request),
        project_id: template.project_id.clone(),
        project_revision: project.revision,
        workflow_revision,
    })
}

#[derive(Clone, Copy, PartialEq, Eq)]
struct BriefVersion {
    size: u64,
    modified: SystemTime,
}

impl BriefVersion {
    fn read(metadata: &Metadata) -> eliot_core::Result<Self> {
        Ok(Self {
            size: metadata.len(),
            modified: modified(metadata)?,
        })
    }
}

#[derive(Default)]
pub(crate) struct Observations {
    queues: HashMap<String, Arc<tokio::sync::Mutex<QueueObservation>>>,
}

#[derive(Default)]
struct QueueObservation {
    folder: PathBuf,
    briefs: HashMap<String, (BriefVersion, Instant)>,
    discovery: Option<Discovery>,
}

impl Observations {
    pub(crate) fn retain_queues(&mut self, active: &HashSet<&str>) {
        let retired: Vec<_> = self
            .queues
            .extract_if(|key, _| !active.contains(key.as_str()))
            .collect();
        if !retired.is_empty() {
            // Releasing a native watcher can wait for its backend thread.
            tokio::task::spawn_blocking(move || drop(retired));
        }
    }
}

// Only unadmitted names need another proof. Notifications are hints: rebuild
// after lost coverage, a silent directory change, or a bounded quiet period.
struct Discovery {
    #[cfg(any(windows, target_os = "linux"))]
    _watcher: notify::RecommendedWatcher,
    changes: Arc<Mutex<Option<HashSet<String>>>>,
    scanned: Instant,
    modified: SystemTime,
    pending: Vec<String>,
}

impl Discovery {
    #[cfg(any(windows, target_os = "linux"))]
    fn start(root: &Path, modified: SystemTime) -> Option<Self> {
        let changes = Arc::new(Mutex::new(Some(HashSet::new())));
        let dirty = Arc::clone(&changes);
        let directory = root.to_owned();
        let watcher = crate::fs_invalidation::watch_events(
            move |event| {
                let mut dirty = dirty.lock_recover();
                let Some(event) = event.filter(|event| !event.paths.is_empty()) else {
                    *dirty = None;
                    return;
                };
                let Some(names) = dirty.as_mut() else { return };
                for path in event.paths {
                    // Bound queued hints only. Overflow falls back to a full walk.
                    if path.parent() != Some(&directory) || names.len() >= 1024 {
                        *dirty = None;
                        return;
                    }
                    if let Some(name) = path.file_name().and_then(|n| n.to_str())
                        && is_brief(name)
                    {
                        names.insert(name.to_owned());
                    }
                }
            },
            vec![(root.to_owned(), notify::RecursiveMode::NonRecursive)],
        )
        .ok()?;
        Some(Self {
            _watcher: watcher,
            changes,
            scanned: Instant::now(),
            modified,
            pending: Vec::new(),
        })
    }

    #[cfg(not(any(windows, target_os = "linux")))]
    fn start(_: &Path, _: SystemTime) -> Option<Self> {
        None
    }

    fn refresh(&mut self, root: &Path, modified: SystemTime) -> Result<bool> {
        if self.scanned.elapsed() >= Duration::from_secs(300) {
            return Ok(false);
        }
        let Some(changes) = self.changes.lock_recover().as_mut().map(std::mem::take) else {
            return Ok(false);
        };
        if changes.is_empty() {
            return Ok(self.modified == modified);
        }
        self.modified = modified;
        self.pending.retain(|name| !changes.contains(name));
        for name in changes {
            if exact_brief(root, &name)? {
                self.pending.push(name);
            }
        }
        self.pending.sort_unstable();
        Ok(true)
    }
}

impl QueueObservation {
    fn candidates(
        &mut self,
        readers: &ProjectionReaders,
        key: &str,
        include: Option<&str>,
    ) -> Result<(Vec<String>, bool)> {
        let root = &self.folder;
        if let Some(name) = include {
            if !exact_brief(root, name)? {
                return Ok((Vec::new(), false));
            }
            return readers
                .read(|store| store.unadmitted_briefs(key, vec![name.to_owned()], include));
        }
        let stamp = fs::metadata(root).and_then(|m| m.modified()).ok();
        // Take the cache out until success so an error cannot consume a hint.
        let mut discovery = self.discovery.take();
        let names = if let (Some(cache), Some(stamp)) = (&mut discovery, stamp)
            && cache.refresh(root, stamp)?
        {
            std::mem::take(&mut cache.pending)
        } else {
            discovery = stamp.and_then(|stamp| Discovery::start(root, stamp));
            brief_names(root)?
        };
        let (pending, blocked) = if names.is_empty() {
            (names, false)
        } else {
            readers.read(|store| store.unadmitted_briefs(key, names, None))?
        };
        if !blocked && let Some(mut cache) = discovery {
            cache.pending.clone_from(&pending);
            self.discovery = Some(cache);
        }
        Ok((pending, blocked))
    }

    fn stable_names(
        &mut self,
        versions: &[(String, BriefVersion)],
        include: Option<&str>,
    ) -> HashSet<String> {
        let now = Instant::now();
        let mut next = HashMap::with_capacity(versions.len());
        let mut stable = HashSet::new();
        for (name, version) in versions {
            let since = self
                .briefs
                .get(name)
                .filter(|(observed, _)| observed == version)
                .map_or(now, |(_, since)| *since);
            if now.duration_since(since)
                >= Duration::from_secs(crate::config::external_timings().intake_stability_secs)
            {
                stable.insert(name.clone());
            }
            next.insert(name.clone(), (*version, since));
        }
        if let Some(name) = include {
            // A targeted read says nothing about any other brief's stability.
            self.briefs.remove(name);
            self.briefs.extend(next);
        } else {
            self.briefs = next;
        }
        stable
    }
}

fn select_brief(
    queue: &mut QueueObservation,
    readers: &ProjectionReaders,
    key: &str,
    folder: &str,
    include: Option<&str>,
) -> eliot_core::Result<(String, String)> {
    let root = canonical_directory(Path::new(folder))?;
    if queue.folder != root {
        *queue = QueueObservation {
            folder: root.clone(),
            ..Default::default()
        };
    }
    let ready_root = root.join(READY_DIRECTORY);
    let ready_root = match fs::symlink_metadata(&ready_root) {
        Ok(metadata) if metadata.is_dir() && !is_link(&metadata) => Some(ready_root),
        Ok(_) => {
            return Err(Error::new(
                ErrorCode::NotAllowed,
                "assignment .ready must be a regular directory",
            ));
        }
        Err(error) if error.kind() == ErrorKind::NotFound => None,
        Err(_) => {
            return Err(Error::new(
                ErrorCode::Unavailable,
                "cannot inspect assignment .ready directory",
            ));
        }
    };
    let (candidates, requires_include) = queue.candidates(readers, key, include)?;
    let mut versions = Vec::with_capacity(candidates.len());
    for name in candidates {
        match fs::symlink_metadata(root.join(&name)) {
            Ok(metadata) if metadata.is_file() && !is_link(&metadata) => {
                versions.push((name, BriefVersion::read(&metadata)?));
            }
            Ok(_) => {}
            Err(error) if error.kind() == ErrorKind::NotFound => {}
            Err(_) => {
                return Err(Error::new(
                    ErrorCode::Unavailable,
                    "cannot inspect assignment brief",
                ));
            }
        }
    }
    let stable = queue.stable_names(&versions, include);
    let mut selected = None;
    let mut settling = false;
    for (name, version) in versions {
        let published = match &ready_root {
            Some(directory) => marker_is_ready(&directory.join(&name), version)?,
            None => false,
        };
        if (published || stable.contains(&name))
            && let Some(text) = read_unchanged_brief(&root.join(&name), version)?
        {
            selected = Some((name, text));
            break;
        }
        settling = true;
    }
    selected.ok_or_else(|| match (settling, requires_include && include.is_none()) {
        (true, _) => Error::new(
            ErrorCode::BriefSettling,
            "assignment briefs are still settling",
        ),
        (false, true) => Error::new(
            ErrorCode::BriefRequiresInclude,
            "an older brief requires explicit Owner inclusion",
        ),
        (false, false) => Error::new(ErrorCode::NotFound, "assignment folder has no new brief")
            .with_where(EMPTY_FOLDER),
    })
}

fn canonical_directory(path: &Path) -> eliot_core::Result<PathBuf> {
    if !path.is_absolute() {
        return Err(Error::new(
            ErrorCode::Invalid,
            "assignment folder must be an absolute path",
        ));
    }
    let metadata = fs::symlink_metadata(path)
        .map_err(|_| Error::new(ErrorCode::Unavailable, "assignment folder is unavailable"))?;
    if !metadata.is_dir() || is_link(&metadata) {
        return Err(Error::new(
            ErrorCode::NotAllowed,
            "assignment folder must be a regular directory",
        ));
    }
    fs::canonicalize(path)
        .map_err(|_| Error::new(ErrorCode::Unavailable, "assignment folder is unavailable"))
}

fn is_brief(name: &str) -> bool {
    name.as_bytes()
        .last_chunk::<3>()
        .is_some_and(|ext| ext.eq_ignore_ascii_case(b".md"))
}

fn exact_brief(root: &Path, name: &str) -> Result<bool> {
    if !is_brief(name) || (cfg!(windows) && name.contains(':')) {
        return Ok(false);
    }
    let path = root.join(name);
    match fs::symlink_metadata(&path) {
        Ok(meta) if meta.is_file() && !is_link(&meta) => {
            // A Windows case or short-name alias must not create a second
            // assignment identity for the same directory entry.
            #[cfg(windows)]
            {
                Ok(fs::canonicalize(&path).map_err(|_| {
                    Error::new(ErrorCode::Unavailable, "cannot resolve assignment brief")
                })? == path)
            }
            #[cfg(not(windows))]
            {
                Ok(true)
            }
        }
        Ok(_) => Ok(false),
        Err(error) if error.kind() == ErrorKind::NotFound => Ok(false),
        Err(_) => Err(Error::new(
            ErrorCode::Unavailable,
            "cannot inspect assignment brief",
        )),
    }
}

fn brief_names(root: &Path) -> eliot_core::Result<Vec<String>> {
    let entries = fs::read_dir(root)
        .map_err(|_| Error::new(ErrorCode::Unavailable, "cannot enumerate assignment folder"))?;
    let mut candidates = Vec::new();
    for entry in entries {
        let entry = entry.map_err(|_| {
            Error::new(
                ErrorCode::Unavailable,
                "cannot read assignment folder entry",
            )
        })?;
        let name = entry.file_name();
        let Ok(name) = name.into_string() else {
            continue;
        };
        if !is_brief(&name) {
            continue;
        }
        let file_type = entry
            .file_type()
            .map_err(|_| Error::new(ErrorCode::Unavailable, "cannot inspect assignment brief"))?;
        if file_type.is_file() {
            candidates.push(name);
        }
    }
    candidates.sort();
    Ok(candidates)
}

fn marker_is_ready(path: &Path, version: BriefVersion) -> eliot_core::Result<bool> {
    match fs::symlink_metadata(path) {
        Ok(marker) if marker.is_file() && !is_link(&marker) && marker.len() == 0 => {
            Ok(modified(&marker)? >= version.modified)
        }
        Ok(_) => Ok(false),
        Err(error) if error.kind() == ErrorKind::NotFound => Ok(false),
        Err(_) => Err(Error::new(
            ErrorCode::Unavailable,
            "cannot inspect brief ready marker",
        )),
    }
}

fn read_unchanged_brief(path: &Path, version: BriefVersion) -> eliot_core::Result<Option<String>> {
    let Some(mut file) = open_brief(path)? else {
        return Ok(None);
    };
    let before = file
        .metadata()
        .map_err(|_| Error::new(ErrorCode::Unavailable, "cannot inspect assignment brief"))?;
    if !before.is_file() || is_link(&before) || BriefVersion::read(&before)? != version {
        return Ok(None);
    }
    let mut bytes = Vec::new();
    (&mut file)
        .take((MAX_EVENT_BYTES + 1) as u64)
        .read_to_end(&mut bytes)
        .map_err(|_| Error::new(ErrorCode::Unavailable, "cannot read assignment brief"))?;
    let after = file
        .metadata()
        .map_err(|_| Error::new(ErrorCode::Unavailable, "cannot inspect assignment brief"))?;
    if BriefVersion::read(&after)? != version {
        return Ok(None);
    }
    if bytes.len() > MAX_EVENT_BYTES {
        return Err(Error::new(
            ErrorCode::FrameTooLarge,
            "assignment brief exceeds the persisted launch text bound",
        ));
    }
    let text = String::from_utf8(bytes)
        .map_err(|_| Error::new(ErrorCode::Invalid, "assignment brief is not UTF-8"))?;
    if text.trim().is_empty() {
        return Err(Error::new(ErrorCode::Invalid, "assignment brief is empty"));
    }
    Ok(Some(text))
}

fn open_brief(path: &Path) -> eliot_core::Result<Option<File>> {
    let mut options = OpenOptions::new();
    options.read(true);
    #[cfg(unix)]
    {
        use std::os::unix::fs::OpenOptionsExt;
        options.custom_flags(libc::O_NOFOLLOW | libc::O_NONBLOCK);
    }
    #[cfg(windows)]
    {
        use std::os::windows::fs::OpenOptionsExt;
        use windows_sys::Win32::Storage::FileSystem::{
            FILE_FLAG_OPEN_REPARSE_POINT, FILE_SHARE_READ,
        };
        options
            .custom_flags(FILE_FLAG_OPEN_REPARSE_POINT)
            .share_mode(FILE_SHARE_READ);
    }
    match options.open(path) {
        Ok(file) => Ok(Some(file)),
        Err(error) if error.kind() == ErrorKind::NotFound => Ok(None),
        #[cfg(windows)]
        Err(error)
            if error.raw_os_error()
                == Some(windows_sys::Win32::Foundation::ERROR_SHARING_VIOLATION as i32) =>
        {
            Ok(None)
        }
        Err(_) => Err(Error::new(
            ErrorCode::Unavailable,
            "cannot open assignment brief",
        )),
    }
}

fn modified(metadata: &Metadata) -> eliot_core::Result<SystemTime> {
    metadata.modified().map_err(|_| {
        Error::new(
            ErrorCode::Unavailable,
            "cannot read assignment file modification time",
        )
    })
}

fn is_link(metadata: &Metadata) -> bool {
    #[cfg(windows)]
    {
        use std::os::windows::fs::MetadataExt;
        use windows_sys::Win32::Storage::FileSystem::FILE_ATTRIBUTE_REPARSE_POINT;
        metadata.file_attributes() & FILE_ATTRIBUTE_REPARSE_POINT != 0
    }
    #[cfg(not(windows))]
    {
        metadata.file_type().is_symlink()
    }
}
