//! File helpers for Swarm-owned directories and Git metadata.
use eliot_core::{Error, ErrorCode, Result};
use std::{
    fs::{self, File},
    io::{Read, Seek, Write},
    path::{Path, PathBuf},
};

pub(crate) mod cleanup;
pub(crate) mod measurement;
pub const STAND_MARKER: &str = ".eliot-stand.json";

fn refused() -> Error {
    Error::new(
        ErrorCode::NotAllowed,
        "script entry is unavailable, linked, busy or unsafe",
    )
}

fn io(error: std::io::Error) -> Error {
    Error::new(ErrorCode::Unavailable, format!("script file I/O: {error}"))
}
fn plain(name: &str) -> Result<()> {
    if name.is_empty()
        || matches!(name, "." | "..")
        || name.ends_with(['.', ' '])
        || name.contains(['/', '\\', ':', '\0'])
        || name.chars().any(char::is_control)
    {
        return Err(refused());
    }
    Ok(())
}

pub(crate) struct Directory {
    pub(crate) path: PathBuf,
}
impl AsRef<Path> for Directory {
    fn as_ref(&self) -> &Path {
        &self.path
    }
}
impl Directory {
    pub(crate) fn open(path: &Path) -> Result<Self> {
        let meta = path.symlink_metadata().map_err(io)?;
        if !meta.is_dir() || crate::platform::is_reparse_point(&meta) {
            return Err(refused());
        }
        Ok(Self {
            path: path.to_owned(),
        })
    }

    fn directory_file(&self) -> std::io::Result<File> {
        let mut options = File::options();
        options.read(true);
        #[cfg(windows)]
        {
            use std::os::windows::fs::OpenOptionsExt;
            options
                .custom_flags(windows_sys::Win32::Storage::FileSystem::FILE_FLAG_BACKUP_SEMANTICS);
        }
        options.open(&self.path)
    }

    pub(crate) fn directory_identities(
        &self,
        _depth: usize,
    ) -> std::io::Result<Vec<eliot_plugin::FileIdentity>> {
        Ok(vec![eliot_plugin::file_identity(&self.directory_file()?)?])
    }
    pub(crate) fn identity(&self) -> Result<String> {
        let id = eliot_plugin::file_identity(&self.directory_file().map_err(io)?).map_err(io)?;
        serde_json::to_string(&id).map_err(|_| refused())
    }
    #[cfg(windows)]
    pub(crate) fn creation_identity(&self) -> Result<String> {
        let created = self
            .path
            .metadata()
            .map_err(io)?
            .created()
            .map_err(io)?
            .duration_since(std::time::UNIX_EPOCH)
            .map_err(|_| refused())?;
        Ok(format!("{}:{}", self.identity()?, created.as_nanos()))
    }
    pub(crate) fn descend(mut self, relative: &str) -> Result<(Self, String)> {
        let mut parts = relative.split('/').peekable();
        while let Some(name) = parts.next() {
            plain(name)?;
            if parts.peek().is_none() {
                return Ok((self, name.to_owned()));
            }
            self = Self::open(&self.path.join(name))?;
        }
        Err(refused())
    }
    pub(crate) fn file(&self, name: &str) -> Result<File> {
        plain(name)?;
        let path = self.path.join(name);
        let meta = path.symlink_metadata().map_err(io)?;
        if !meta.is_file() || crate::platform::is_reparse_point(&meta) {
            return Err(refused());
        }
        File::open(path).map_err(io)
    }
    pub(crate) fn create_directory(&self, name: &str) -> Result<Self> {
        plain(name)?;
        let path = self.path.join(name);
        fs::create_dir(&path).map_err(io)?;
        Self::open(&path)
    }
    pub(crate) fn create_private_child(&self, name: &str) -> Result<Self> {
        plain(name)?;
        let path = self.path.join(name);
        #[cfg(windows)]
        if !crate::platform::windows::create_private_directory(&path)? {
            return Err(refused());
        }
        #[cfg(unix)]
        {
            use std::os::unix::fs::DirBuilderExt;
            fs::DirBuilder::new()
                .mode(0o700)
                .create(&path)
                .map_err(io)?;
        }
        Self::open(&path)
    }
    pub(crate) fn open_chat_child(&self, name: &str) -> Result<Option<Self>> {
        plain(name)?;
        let path = self.path.join(name);
        if !path.try_exists().map_err(io)? {
            return Ok(None);
        }
        Self::open(&path).map(Some)
    }
    #[cfg(windows)]
    pub(crate) fn canonical_edit_hint(&self, hint: &str) -> Result<Option<String>> {
        if !Path::new(hint).is_relative() {
            return Ok(None);
        }
        let Ok(path) = self.path.join(hint).canonicalize() else {
            return Ok(None);
        };
        let root = self.path.canonicalize().map_err(io)?;
        Ok(Some(
            path.strip_prefix(root)
                .map_err(|_| refused())?
                .to_string_lossy()
                .replace('\\', "/"),
        ))
    }
    pub(crate) fn replace(
        &self,
        name: &str,
        original: File,
        expected: &[u8],
        bytes: &[u8],
    ) -> Result<()> {
        // Windows cannot rename over the caller's open destination.
        drop(original);
        if read(&mut self.file(name)?)? != expected {
            return Err(refused());
        }
        crate::platform::data_dir::replace_file_atomically(&self.path, name, bytes, false)
    }
    pub(crate) fn publish_new(&self, name: &str, bytes: &[u8]) -> Result<()> {
        plain(name)?;
        File::create_new(self.path.join(name))
            .and_then(|mut file| file.write_all(bytes))
            .map_err(io)
    }
    pub(crate) fn remove_file(&self, name: &str, expected: &[u8]) -> Result<()> {
        self.remove_update_file_if(name, |f| Ok(read(f)? == expected))?
            .then_some(())
            .ok_or_else(refused)
    }
    pub(crate) fn remove_update_image(
        &self,
        name: &str,
        expected_digest: Option<&str>,
    ) -> Result<bool> {
        self.remove_update_file_if(name, |file| match expected_digest {
            Some(expected) => Ok(super::binary_reader_sha256(file)? == expected),
            None => Ok(true),
        })
    }

    pub(crate) fn remove_update_file_if(
        &self,
        name: &str,
        verify: impl FnOnce(&mut File) -> Result<bool>,
    ) -> Result<bool> {
        if !verify(&mut self.file(name)?)? {
            return Ok(false);
        }
        fs::remove_file(self.path.join(name)).map_err(|e| {
            if e.raw_os_error().is_some_and(|n| matches!(n, 32 | 33)) {
                Error::new(ErrorCode::Busy, e.to_string())
            } else {
                io(e)
            }
        })?;
        Ok(true)
    }
}
pub(crate) fn directory_identity(path: &Path) -> Result<String> {
    Directory::open(path)?.identity()
}
pub(crate) fn read(file: &mut File) -> Result<Vec<u8>> {
    file.rewind().map_err(io)?;
    let mut bytes = vec![];
    file.take(262145).read_to_end(&mut bytes).map_err(io)?;
    if bytes.len() > 262144 {
        return Err(refused());
    }
    Ok(bytes)
}
