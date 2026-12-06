//! Handle-relative preparation and removal of a tagged Linux cache.
use super::TaggedWorktreeCache;
use crate::platform::script_file::{
    linux_capture_at, linux_clear_stage_fence, linux_remove_stage, linux_restore_at,
    linux_unlink_at, private_linux_stage,
};
use eliot_core::{Error, ErrorCode, ExecutionScope};
use std::ffi::{CStr, CString};
use std::fs::File;
use std::io::{self, Read as _};
use std::os::fd::AsRawFd;
use std::os::unix::ffi::OsStrExt;
use std::os::unix::fs::MetadataExt as _;
use std::path::{Component, Path, PathBuf};
use std::time::Instant;

mod staging;
use staging::{Stage, StageRecord, StageRoot};

const TAG: &str = "CACHEDIR.TAG";
const MAX_ENTRIES: usize = 100_000;
const MAX_DEPTH: usize = 32;

pub(super) struct PreparedCache {
    root: Node,
    root_name: CString,
    bytes: u64,
    deadline: Instant,
    expected_root: PathBuf,
    expected_root_identity: String,
    expected_cache: PathBuf,
    root_device: u64,
    root_mount: u64,
}

impl PreparedCache {
    pub(super) fn bytes(&self) -> u64 {
        self.bytes
    }

    pub(super) fn remove(
        self,
        worktrees: &Path,
        owner: ExecutionScope,
    ) -> std::result::Result<u64, (Box<Error>, u64)> {
        let mut removed = 0;
        self.remove_bound(worktrees, owner, &mut removed)
            .map(|()| removed)
            .map_err(|error| (Box::new(error), removed))
    }

    fn remove_bound(
        &self,
        worktrees: &Path,
        owner: ExecutionScope,
        removed: &mut u64,
    ) -> Result<(), Error> {
        let (worktree, parent) = self.open_bound_parent()?;
        let current = open_dir_at(parent.as_raw_fd(), &self.root_name)?;
        self.verify_cache(&current)?;
        let checkout = relative_bytes(&self.expected_root, worktrees)?;
        let cache = relative_bytes(&self.expected_cache, &self.expected_root)?;
        let root = StageRoot::open(worktrees, true)?
            .ok_or_else(|| refused("managed cache staging root is unavailable"))?;
        let stage = root.create(StageRecord {
            checkout,
            cache,
            worktree_identity: creation_identity(&worktree)?,
            parent_identity: creation_identity(&parent)?,
            cache_identity: creation_identity(&self.root.file)?,
            owner,
        })?;
        let captured = self.capture(&stage, &parent);
        if let Err(error) = captured {
            // Clear only an empty unapplied stage. If capture or sync was
            // uncertain, the durable record lets recovery read it back.
            if !entry_present(&stage)? {
                stage.clear()?;
            }
            return Err(error);
        }
        remove_captured(&stage, &self.root, self.deadline, removed)
    }

    fn capture(&self, stage: &Stage, parent: &File) -> Result<(), Error> {
        ensure_same_mount(&stage.directory, self.root_device, self.root_mount)?;
        self.origin_parent_matches(parent)?;
        stage.confirm_location()?;
        check_removal_deadline(self.deadline)?;
        linux_capture_at(
            parent.as_raw_fd(),
            &self.root_name,
            stage.directory.as_raw_fd(),
            c"entry",
        )
        .map_err(|error| unavailable("tagged cache could not be moved into staging", error))?;
        stage.directory.sync_all().map_err(io_error)?;
        parent.sync_all().map_err(io_error)?;
        self.origin_parent_matches(parent)?;
        let captured = open_captured(stage)?;
        self.verify_cache(&captured)?;
        self.root.checked_tag(&c_name(TAG.as_bytes())?)?;
        stage.seal()
    }

    fn origin_parent_matches(&self, expected: &File) -> Result<(), Error> {
        let (_, parent) = self.open_bound_parent()?;
        if eliot_plugin::file_identity(&parent).map_err(io_error)?
            != eliot_plugin::file_identity(expected).map_err(io_error)?
        {
            return Err(refused("tagged cache parent moved during capture"));
        }
        Ok(())
    }

    fn open_bound_parent(&self) -> Result<(File, File), Error> {
        let root = open_absolute(&self.expected_root)?;
        if identity(&root)? != self.expected_root_identity || is_stand(&root)? {
            return Err(refused("worktree cache root changed before removal"));
        }
        let relative = self
            .expected_cache
            .strip_prefix(&self.expected_root)
            .map_err(|_| refused("tagged cache escaped its worktree root"))?;
        let parent = walk_cache_parent(&root, relative, (self.root_device, self.root_mount))?;
        Ok((root, parent))
    }

    fn verify_cache(&self, directory: &File) -> Result<(), Error> {
        ensure_same_mount(directory, self.root_device, self.root_mount)?;
        if protected(directory)? || identity(directory)? != identity(&self.root.file)? {
            return Err(refused("tagged cache changed before removal"));
        }
        Ok(())
    }
}

fn relative_bytes(path: &Path, root: &Path) -> Result<Vec<u8>, Error> {
    let relative = path
        .strip_prefix(root)
        .map_err(|_| refused("cache capture escaped the managed worktrees root"))?;
    Ok(relative.as_os_str().as_bytes().to_vec())
}

fn walk_cache_parent(root: &File, relative: &Path, boundary: (u64, u64)) -> Result<File, Error> {
    let relative_parent = relative
        .parent()
        .ok_or_else(|| refused("cache capture has no original parent"))?;
    let mut parent = root.try_clone().map_err(io_error)?;
    ensure_same_mount(&parent, boundary.0, boundary.1)?;
    for component in relative_parent.components() {
        let Component::Normal(name) = component else {
            return Err(refused("invalid original cache path"));
        };
        parent = open_dir_at(parent.as_raw_fd(), &c_name(name.as_bytes())?)?;
        ensure_same_mount(&parent, boundary.0, boundary.1)?;
        if protected(&parent)? {
            return Err(refused(
                "cache capture crosses a repository or stand boundary",
            ));
        }
    }
    Ok(parent)
}

fn entry_present(stage: &Stage) -> Result<bool, Error> {
    stage.confirm_location()?;
    match stat_at_raw(stage.directory.as_raw_fd(), c"entry") {
        Ok(_) => Ok(true),
        Err(error) if error.kind() == io::ErrorKind::NotFound => Ok(false),
        Err(error) => Err(io_error(error)),
    }
}

fn open_captured(stage: &Stage) -> Result<File, Error> {
    stage.confirm_location()?;
    let captured = open_dir_at(stage.directory.as_raw_fd(), c"entry")?;
    let (device, mount) = mount_boundary(&stage.directory)?;
    ensure_same_mount(&captured, device, mount)?;
    if creation_identity(&captured)? != stage.record.cache_identity {
        return Err(refused(
            "captured cache identity differs from the durable record",
        ));
    }
    Ok(captured)
}

fn remove_captured(
    stage: &Stage,
    node: &Node,
    deadline: Instant,
    removed: &mut u64,
) -> Result<(), Error> {
    let location = CacheLocation {
        root: &node.file,
        path: stage.path.join("entry"),
    };
    location.confirm(&node.file).map_err(io_error)?;
    if node.tag.is_some() {
        node.remove_contents(true, deadline, removed, &location)?;
    } else if !node.entries.is_empty() {
        return Err(refused("remaining cache entries have no tag"));
    }
    let captured = open_captured(stage)?;
    location.confirm(&captured).map_err(io_error)?;
    linux_unlink_at(stage.directory.as_raw_fd(), c"entry", true)
        .map_err(|error| unavailable("tagged cache directory could not be removed", error))?;
    stage.directory.sync_all().map_err(io_error)?;
    stage.clear()
}

pub(in crate::router::cleanup) struct StageRecovery {
    pub(in crate::router::cleanup) owner: Option<ExecutionScope>,
    pub(in crate::router::cleanup) worktree: PathBuf,
    pub(in crate::router::cleanup) path: PathBuf,
    pub(in crate::router::cleanup) bytes: u64,
    pub(in crate::router::cleanup) error: Option<Error>,
}

pub(in crate::router::cleanup) fn recover_stages(
    worktrees: &Path,
    deadline: Instant,
) -> Result<Vec<StageRecovery>, Error> {
    let Some(root) = StageRoot::open(worktrees, false)? else {
        return Ok(Vec::new());
    };
    let mut results = Vec::new();
    for name in root.entries()? {
        if Instant::now() >= deadline {
            break;
        }
        let stage = match root.read(&name) {
            Ok(stage) => stage,
            Err(error) => {
                if root.clear_abandoned_reservation(&name).unwrap_or(false) {
                    continue;
                }
                results.push(StageRecovery {
                    owner: None,
                    worktree: PathBuf::new(),
                    path: PathBuf::from(std::ffi::OsStr::from_bytes(name.as_bytes())),
                    bytes: 0,
                    error: Some(error),
                });
                continue;
            }
        };
        let worktree = worktrees.join(relative_path(&stage.record.checkout));
        let relative = relative_path(&stage.record.cache);
        let mut bytes = 0;
        let error = recover_stage(&stage, &worktree, relative, deadline, &mut bytes).err();
        results.push(StageRecovery {
            owner: Some(stage.record.owner),
            path: worktree.join(relative),
            worktree,
            bytes,
            error,
        });
    }
    Ok(results)
}

fn recover_stage(
    stage: &Stage,
    worktree: &Path,
    relative: &Path,
    deadline: Instant,
    removed: &mut u64,
) -> Result<(), Error> {
    if !entry_present(stage)? {
        return stage.clear();
    }
    let sealed = stage.sealed()?;
    let captured = open_captured(stage)?;
    let location = CacheLocation {
        root: &captured,
        path: stage.path.join("entry"),
    };
    let boundary = mount_boundary(&captured)?;
    let mut budget = MAX_ENTRIES;
    let mut node = inspect_directory(
        captured.try_clone().map_err(io_error)?,
        None,
        boundary,
        deadline,
        &mut budget,
        0,
        sealed.then_some(&location),
    )?;
    let tag_name = c_name(TAG.as_bytes())?;
    node.tag = match open_file_at(captured.as_raw_fd(), &tag_name) {
        Ok(file) => Some(file),
        Err(error) if error.code == ErrorCode::NotFound => None,
        Err(error) => return Err(error),
    };
    if !sealed {
        verify_interrupted_source(stage, worktree, relative)?;
        node.checked_tag(&tag_name)?;
        stage.seal()?;
    }
    remove_captured(stage, &node, deadline, removed)
}

fn verify_interrupted_source(stage: &Stage, worktree: &Path, relative: &Path) -> Result<(), Error> {
    let root = open_absolute(worktree)?;
    if creation_identity(&root)? != stage.record.worktree_identity || is_stand(&root)? {
        return Err(refused(
            "original worktree for interrupted cache capture changed",
        ));
    }
    let parent = walk_cache_parent(&root, relative, mount_boundary(&stage.directory)?)?;
    let original_parent = worktree.join(
        relative
            .parent()
            .ok_or_else(|| refused("cache parent missing"))?,
    );
    if creation_identity(&parent)? != stage.record.parent_identity
        || !descriptor_at(&parent, &original_parent)
    {
        return Err(refused(
            "original parent for interrupted cache capture changed",
        ));
    }
    Ok(())
}

fn relative_path(bytes: &[u8]) -> &Path {
    Path::new(std::ffi::OsStr::from_bytes(bytes))
}

struct CacheLocation<'a> {
    root: &'a File,
    path: PathBuf,
}

impl CacheLocation<'_> {
    fn confirm(&self, parent: &File) -> io::Result<()> {
        if !descriptor_at(self.root, &self.path)
            || !descriptor_path(parent)?.starts_with(&self.path)
        {
            return Err(io::Error::new(
                io::ErrorKind::PermissionDenied,
                "tagged cache moved outside its private staging",
            ));
        }
        Ok(())
    }
}

fn descriptor_path(directory: &File) -> io::Result<PathBuf> {
    std::fs::read_link(format!("/proc/self/fd/{}", directory.as_raw_fd()))
}

fn descriptor_at(directory: &File, path: &Path) -> bool {
    descriptor_path(directory).is_ok_and(|actual| actual == path)
}

struct Node {
    file: File,
    parent: Option<File>,
    name: CString,
    tag: Option<File>,
    entries: Vec<Entry>,
}

enum Entry {
    Directory(Node),
    File {
        file: File,
        name: CString,
        bytes: u64,
        device: u64,
        inode: u64,
        links: u64,
    },
}

pub(super) fn prepare(
    root: &Path,
    root_identity: &str,
    candidate: &TaggedWorktreeCache,
    deadline: Instant,
) -> Result<PreparedCache, Error> {
    if !root.is_absolute() || !candidate.path.is_absolute() {
        return Err(refused("tagged cache paths must be absolute"));
    }
    let root_file = open_absolute(root)?;
    if identity(&root_file)? != root_identity {
        return Err(refused("worktree cache root changed"));
    }
    let relative = candidate
        .path
        .strip_prefix(root)
        .map_err(|_| refused("tagged cache is outside its worktree root"))?;
    let names = relative
        .components()
        .map(|component| match component {
            Component::Normal(name) => c_name(name.as_bytes()),
            _ => Err(refused("invalid tagged cache path")),
        })
        .collect::<Result<Vec<_>, _>>()?;
    if names.is_empty() {
        return Err(refused("tagged cache cannot be the worktree root"));
    }
    let root_name = names.last().unwrap().clone();
    let mut current = root_file;
    if is_stand(&current)? {
        return Err(refused(
            "worktree cache root is a protected stand directory",
        ));
    }
    let root_device = current.metadata().map_err(io_error)?.dev();
    let root_mount = mount_id(&current).map_err(io_error)?;
    let mut parent_handles = Vec::new();
    for name in &names {
        let child = open_dir_at(current.as_raw_fd(), name)?;
        ensure_same_mount(&child, root_device, root_mount)?;
        if protected(&child)? {
            return Err(refused(
                "tagged cache crosses a repository or stand boundary",
            ));
        }
        parent_handles.push(current);
        current = child;
    }
    if identity(&current)? != candidate.identity {
        return Err(refused("tagged cache identity changed"));
    }
    let tag_name = c_name(TAG.as_bytes())?;
    let mut tag = open_file_at(current.as_raw_fd(), &tag_name)?;
    ensure_same_mount(&tag, root_device, root_mount)?;
    if !crate::platform::script_file::valid_cache_tag(&mut tag)
        || tag.metadata().map_err(io_error)?.nlink() != 1
    {
        return Err(refused("tagged cache marker is invalid"));
    }
    let mut budget = MAX_ENTRIES;
    let mut tree = inspect_directory(
        current,
        parent_handles.pop(),
        (root_device, root_mount),
        deadline,
        &mut budget,
        0,
        None,
    )?;
    tree.name = root_name.clone();
    tree.tag = Some(tag);
    let bytes = tree.total_bytes()?;
    Ok(PreparedCache {
        root: tree,
        root_name,
        bytes,
        deadline,
        expected_root: root.to_owned(),
        expected_root_identity: root_identity.to_owned(),
        expected_cache: candidate.path.clone(),
        root_device,
        root_mount,
    })
}

fn inspect_directory(
    file: File,
    parent: Option<File>,
    boundary: (u64, u64),
    deadline: Instant,
    budget: &mut usize,
    depth: usize,
    recovery: Option<&CacheLocation<'_>>,
) -> Result<Node, Error> {
    if depth > MAX_DEPTH {
        return Err(refused("tagged cache directory depth limit exceeded"));
    }
    ensure_same_mount(&file, boundary.0, boundary.1)?;
    if protected(&file)? {
        return Err(refused("tagged cache contains a repository or stand"));
    }
    let dir = std::fs::read_dir(format!("/proc/self/fd/{}", file.as_raw_fd())).map_err(io_error)?;
    let mut entries = Vec::new();
    for entry in dir {
        if Instant::now() >= deadline {
            return Err(Error::new(
                ErrorCode::Unavailable,
                "tagged cache preparation deadline elapsed",
            ));
        }
        *budget = budget
            .checked_sub(1)
            .ok_or_else(|| refused("tagged cache entry limit exceeded"))?;
        let entry = entry.map_err(io_error)?;
        let file_name = entry.file_name();
        let name = c_name(file_name.as_bytes())?;
        let name_bytes = file_name.as_bytes();
        if name_bytes
            .starts_with(crate::platform::script_file::LINUX_CLEANUP_STAGE_PREFIX.as_bytes())
        {
            if let Some(location) = recovery {
                restore_entry_stage(&file, &name, location)?;
                return Err(Error::new(
                    ErrorCode::Interrupted,
                    "interrupted cache entry restored; retry with a fresh directory scan",
                ));
            }
            return Err(refused("tagged cache contains retained cleanup staging"));
        }
        if depth == 0 && name_bytes == TAG.as_bytes() {
            // Keep the marker in place until every other entry is gone.
            continue;
        }
        let stat = stat_at(file.as_raw_fd(), &name)?;
        if stat.st_mode & libc::S_IFMT == libc::S_IFLNK {
            return Err(refused("tagged cache contains a symbolic link"));
        }
        if u128::from(stat.st_dev) != u128::from(boundary.0) {
            return Err(refused("tagged cache crosses a filesystem boundary"));
        }
        match stat.st_mode & libc::S_IFMT {
            libc::S_IFDIR => {
                let child = open_dir_at(file.as_raw_fd(), &name)?;
                if !same_identity(&child, &stat)?
                    || !same_identity(&child, &stat_at(file.as_raw_fd(), &name)?)?
                {
                    return Err(refused("tagged cache changed during preparation"));
                }
                let mut node = inspect_directory(
                    child,
                    Some(file.try_clone().map_err(io_error)?),
                    boundary,
                    deadline,
                    budget,
                    depth + 1,
                    recovery,
                )?;
                node.name = name;
                entries.push(Entry::Directory(node));
            }
            libc::S_IFREG => {
                let child = open_file_at(file.as_raw_fd(), &name)?;
                ensure_same_mount(&child, boundary.0, boundary.1)?;
                if child.metadata().map_err(io_error)?.nlink() == 0 {
                    return Err(refused("tagged cache file has no links"));
                }
                if !same_identity(&child, &stat)? {
                    return Err(refused("tagged cache changed during preparation"));
                }
                let metadata = child.metadata().map_err(io_error)?;
                entries.push(Entry::File {
                    file: child,
                    name,
                    bytes: metadata.len(),
                    device: metadata.dev(),
                    inode: metadata.ino(),
                    links: metadata.nlink(),
                });
            }
            _ => return Err(refused("tagged cache contains a special file")),
        }
    }
    Ok(Node {
        file,
        parent,
        name: CString::new(Vec::new()).unwrap(),
        tag: None,
        entries,
    })
}

fn restore_entry_stage(
    parent: &File,
    name: &CStr,
    location: &CacheLocation<'_>,
) -> Result<(), Error> {
    let stage = open_dir_at(parent.as_raw_fd(), name)?;
    let (device, mount) = mount_boundary(parent)?;
    ensure_same_mount(&stage, device, mount)?;
    if !private_linux_stage(&stage).map_err(io_error)? {
        return Err(refused("retained cache entry stage is not private"));
    }
    if !staging::valid_stage_name(name.to_bytes()) {
        return Err(refused("retained cache entry stage has an unknown name"));
    }
    let mut has_record = false;
    let mut has_entry = false;
    for entry in
        std::fs::read_dir(format!("/proc/self/fd/{}", stage.as_raw_fd())).map_err(io_error)?
    {
        let entry = entry.map_err(io_error)?;
        match entry.file_name().as_bytes() {
            b".eliot-stand.json" => has_record = true,
            b"entry" => has_entry = true,
            _ => {
                return Err(refused(
                    "retained cache entry stage has unexpected contents",
                ));
            }
        }
    }
    if !has_record && !has_entry {
        location.confirm(&stage).map_err(io_error)?;
        linux_remove_stage(parent.as_raw_fd(), name, &stage).map_err(io_error)?;
        return parent.sync_all().map_err(io_error);
    }
    let marker =
        crate::platform::script_file::linux_open_file_at(stage.as_raw_fd(), c".eliot-stand.json")
            .map_err(io_error)?;
    ensure_same_mount(&marker, device, mount)?;
    let meta = marker.metadata().map_err(io_error)?;
    if !meta.is_file()
        || meta.nlink() != 1
        || meta.mode() & 0o7777 != 0o600
        || meta.uid() != stage.metadata().map_err(io_error)?.uid()
        || meta.len() > 255
    {
        return Err(refused("retained cache entry record is invalid"));
    }
    if !has_entry {
        location.confirm(&stage).map_err(io_error)?;
        return linux_clear_stage_fence(parent.as_raw_fd(), name, &stage).map_err(io_error);
    }
    let mut bytes = Vec::new();
    marker.take(256).read_to_end(&mut bytes).map_err(io_error)?;
    let original = c_name(&bytes)?;
    location.confirm(&stage).map_err(io_error)?;
    match stat_at_raw(stage.as_raw_fd(), c"entry") {
        Ok(_) => {
            linux_restore_at(stage.as_raw_fd(), c"entry", parent.as_raw_fd(), &original).map_err(
                |error| unavailable("interrupted cache entry could not be restored", error),
            )?;
            stage.sync_all().map_err(io_error)?;
            parent.sync_all().map_err(io_error)?;
        }
        Err(error) if error.kind() == io::ErrorKind::NotFound => {}
        Err(error) => return Err(io_error(error)),
    }
    linux_clear_stage_fence(parent.as_raw_fd(), name, &stage).map_err(io_error)
}

impl Node {
    fn checked_tag(&self, name: &CString) -> Result<&File, Error> {
        let tag = self
            .tag
            .as_ref()
            .ok_or_else(|| refused("prepared cache marker handle missing"))?;
        let mut current = open_file_at(self.file.as_raw_fd(), name)?;
        if eliot_plugin::file_identity(&current).map_err(io_error)?
            != eliot_plugin::file_identity(tag).map_err(io_error)?
            || mount_boundary(&current)? != mount_boundary(&self.file)?
            || current.metadata().map_err(io_error)?.nlink() != 1
            || !crate::platform::script_file::valid_cache_tag(&mut current)
        {
            return Err(refused("tagged cache marker changed before removal"));
        }
        Ok(tag)
    }

    fn total_bytes(&self) -> Result<u64, Error> {
        let mut files = std::collections::HashMap::<(u64, u64), (u64, u64, u64)>::new();
        self.collect_file_links(&mut files)?;
        Ok(files
            .values()
            .filter(|(_, count, links)| count == links)
            .map(|(bytes, _, _)| *bytes)
            .sum())
    }

    fn collect_file_links(
        &self,
        files: &mut std::collections::HashMap<(u64, u64), (u64, u64, u64)>,
    ) -> Result<(), Error> {
        if let Some(tag) = &self.tag {
            let metadata = tag.metadata().map_err(io_error)?;
            if metadata.nlink() == 1 {
                files.insert((metadata.dev(), metadata.ino()), (metadata.len(), 1, 1));
            }
        }
        for entry in &self.entries {
            match entry {
                Entry::Directory(node) => node.collect_file_links(files)?,
                Entry::File {
                    bytes,
                    device,
                    inode,
                    links,
                    ..
                } => {
                    let item = files
                        .entry((*device, *inode))
                        .or_insert((*bytes, 0, *links));
                    item.0 = *bytes;
                    item.1 = item.1.saturating_add(1);
                }
            }
        }
        Ok(())
    }

    fn remove_contents(
        &self,
        is_root: bool,
        deadline: Instant,
        removed: &mut u64,
        location: &CacheLocation<'_>,
    ) -> Result<(), Error> {
        if protected(&self.file)? {
            return Err(refused("tagged cache contains a repository or stand"));
        }
        if is_root {
            self.checked_tag(&c_name(TAG.as_bytes())?)?;
        } else {
            let parent = self
                .parent
                .as_ref()
                .ok_or_else(|| refused("cache directory parent handle missing"))?;
            if !same_identity(&self.file, &stat_at(parent.as_raw_fd(), &self.name)?)? {
                return Err(refused("tagged cache directory changed before traversal"));
            }
        }
        for entry in &self.entries {
            check_removal_deadline(deadline)?;
            match entry {
                Entry::Directory(node) => {
                    node.remove_contents(false, deadline, removed, location)?;
                    let parent = node
                        .parent
                        .as_ref()
                        .ok_or_else(|| refused("cache directory parent handle missing"))?;
                    checked_unlink(parent, &node.name, &node.file, true, location).map_err(
                        |error| {
                            unavailable("tagged cache subdirectory could not be removed", error)
                        },
                    )?;
                }
                Entry::File { file, name, .. } => {
                    let reclaimed = checked_unlink(&self.file, name, file, false, location)
                        .map_err(|error| {
                            unavailable("tagged cache file could not be removed", error)
                        })?;
                    *removed = removed.saturating_add(reclaimed);
                }
            }
        }
        if is_root {
            check_removal_deadline(deadline)?;
            let tag_os = std::ffi::OsStr::from_bytes(TAG.as_bytes());
            for entry in std::fs::read_dir(format!("/proc/self/fd/{}", self.file.as_raw_fd()))
                .map_err(io_error)?
            {
                let entry = entry.map_err(io_error)?;
                if entry.file_name() != tag_os {
                    return Err(refused("tagged cache changed during removal"));
                }
            }
            let tag_name = c_name(TAG.as_bytes())?;
            let tag = self.checked_tag(&tag_name)?;
            let reclaimed = checked_unlink(&self.file, &tag_name, tag, false, location)
                .map_err(|error| unavailable("tagged cache marker could not be removed", error))?;
            *removed = removed.saturating_add(reclaimed);
        }
        Ok(())
    }
}

fn check_removal_deadline(deadline: Instant) -> Result<(), Error> {
    if Instant::now() >= deadline {
        return Err(unavailable(
            "tagged cache removal deadline elapsed",
            io::ErrorKind::TimedOut.into(),
        ));
    }
    Ok(())
}

fn open_absolute(path: &Path) -> Result<File, Error> {
    let root = CString::new("/").expect("static path has no nul");
    let mut current = open_dir_at(libc::AT_FDCWD, &root)?;
    for component in path.components() {
        if let Component::Normal(name) = component {
            current = open_dir_at(current.as_raw_fd(), &c_name(name.as_bytes())?)?;
        }
    }
    Ok(current)
}

fn open_dir_at(parent: i32, name: &CStr) -> Result<File, Error> {
    crate::platform::script_file::linux_open_dir_at(parent, name).map_err(io_error)
}

fn open_file_at(parent: i32, name: &CString) -> Result<File, Error> {
    let file = crate::platform::script_file::linux_open_file_at(parent, name).map_err(io_error)?;
    if !file.metadata().map_err(io_error)?.is_file() {
        return Err(refused("tagged cache entry is not a regular file"));
    }
    Ok(file)
}

fn stat_at(parent: i32, name: &CString) -> Result<libc::stat, Error> {
    stat_at_raw(parent, name).map_err(io_error)
}

fn stat_at_raw(parent: i32, name: &CStr) -> io::Result<libc::stat> {
    crate::platform::script_file::linux_stat_at(parent, name)
}

fn same_identity(file: &File, stat: &libc::stat) -> Result<bool, Error> {
    same_identity_io(file, stat).map_err(io_error)
}

fn checked_unlink(
    parent: &File,
    name: &CStr,
    file: &File,
    directory: bool,
    location: &CacheLocation<'_>,
) -> io::Result<u64> {
    location.confirm(parent)?;
    crate::platform::script_file::linux_checked_unlink_at(
        parent.as_raw_fd(),
        name,
        file,
        directory,
        |stage| location.confirm(stage),
    )?;
    if directory {
        return Ok(0);
    }
    let metadata = file.metadata()?;
    Ok(if metadata.nlink() == 0 {
        metadata.len()
    } else {
        0
    })
}

fn same_identity_io(file: &File, stat: &libc::stat) -> io::Result<bool> {
    let metadata = file.metadata()?;
    Ok(u128::from(metadata.dev()) == u128::from(stat.st_dev)
        && u128::from(metadata.ino()) == u128::from(stat.st_ino))
}

fn protected(directory: &File) -> Result<bool, Error> {
    Ok(present(directory, ".git")?
        || is_stand(directory)?
        || (present(directory, "HEAD")?
            && present(directory, "objects")?
            && present(directory, "refs")?))
}

fn is_stand(directory: &File) -> Result<bool, Error> {
    Ok(present(directory, "daemon.lock")?
        || present(directory, crate::stand_cleanup::STAND_MARKER)?)
}

fn present(directory: &File, name: &str) -> Result<bool, Error> {
    match stat_at(directory.as_raw_fd(), &c_name(name.as_bytes())?) {
        Ok(_) => Ok(true),
        Err(error) if error.code == ErrorCode::NotFound => Ok(false),
        Err(error) => Err(error),
    }
}

fn mount_id(file: &File) -> io::Result<u64> {
    crate::platform::script_file::linux_mount_id(file)
}

fn ensure_same_mount(file: &File, device: u64, mount: u64) -> Result<(), Error> {
    if mount_boundary(file)? != (device, mount) {
        return Err(refused("tagged cache crosses a mount boundary"));
    }
    Ok(())
}

pub(super) fn mount_boundary(file: &File) -> Result<(u64, u64), Error> {
    let device = file.metadata().map_err(io_error)?.dev();
    Ok((device, mount_id(file).map_err(io_error)?))
}

fn identity(file: &File) -> Result<String, Error> {
    serde_json::to_string(&eliot_plugin::file_identity(file).map_err(io_error)?)
        .map_err(|_| refused("tagged cache identity is unavailable"))
}

fn creation_identity(file: &File) -> Result<String, Error> {
    let birth = file
        .metadata()
        .and_then(|metadata| metadata.created())
        .map_err(io_error)?
        .duration_since(std::time::UNIX_EPOCH)
        .map_err(|_| refused("cache directory creation time is unavailable"))?;
    Ok(format!("{}:{}", identity(file)?, birth.as_nanos()))
}

fn c_name(bytes: &[u8]) -> Result<CString, Error> {
    if bytes.is_empty() || bytes == b"." || bytes == b".." || bytes.contains(&b'/') {
        return Err(refused("invalid cache entry name"));
    }
    CString::new(bytes).map_err(|_| refused("invalid cache entry name"))
}

fn io_error(error: io::Error) -> Error {
    if error.kind() == io::ErrorKind::NotFound {
        Error::new(ErrorCode::NotFound, "tagged cache entry is absent")
    } else {
        Error::new(
            ErrorCode::Unavailable,
            format!("tagged cache filesystem operation failed: {error}"),
        )
    }
}

fn unavailable(message: &str, error: io::Error) -> Error {
    Error::new(ErrorCode::Unavailable, format!("{message}: {error}"))
}

fn refused(message: &str) -> Error {
    Error::new(ErrorCode::NotAllowed, message)
}
