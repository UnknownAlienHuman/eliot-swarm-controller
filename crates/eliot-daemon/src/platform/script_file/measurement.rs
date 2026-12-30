//! Incremental logical sizes for the disk usage view.
use std::{fs, path::PathBuf, time::Instant};

pub(crate) struct DirectoryWalk {
    root: Option<PathBuf>,
    pending: Vec<fs::ReadDir>,
    bytes: u64,
}
impl DirectoryWalk {
    pub(crate) fn new(root: PathBuf) -> Self {
        Self {
            root: Some(root),
            pending: Vec::new(),
            bytes: 0,
        }
    }
    pub(crate) fn advance(
        &mut self,
        deadline: Option<Instant>,
        limit: usize,
    ) -> Result<Option<u64>, &'static str> {
        if let Some(root) = self.root.take() {
            match root.symlink_metadata() {
                Err(e) if e.kind() == std::io::ErrorKind::NotFound => return Ok(Some(0)),
                Ok(m) if m.is_dir() && !crate::platform::is_reparse_point(&m) => self
                    .pending
                    .push(fs::read_dir(root).map_err(|_| "unavailable")?),
                _ => return Err("unavailable"),
            }
        }
        for _ in 0..limit {
            if deadline.is_some_and(|end| Instant::now() >= end) {
                break;
            }
            let Some(dir) = self.pending.last_mut() else {
                return Ok(Some(self.bytes));
            };
            let Some(entry) = dir.next() else {
                self.pending.pop();
                continue;
            };
            let entry = entry.map_err(|_| "unavailable")?;
            let m = entry.metadata().map_err(|_| "unavailable")?;
            if crate::platform::is_reparse_point(&m) {
                continue;
            }
            if m.is_dir() {
                self.pending
                    .push(fs::read_dir(entry.path()).map_err(|_| "unavailable")?);
            } else {
                self.bytes = self.bytes.saturating_add(m.len());
            }
        }
        Ok(None)
    }
}
