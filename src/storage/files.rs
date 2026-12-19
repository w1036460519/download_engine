//! 文件同步和复核始终在数据库事务外执行。只访问任务明确提供的单个普通文件。
use super::Checkpoint;
use crate::Error;
use serde::{Deserialize, Serialize};
use sha2::{Digest, Sha256};
use std::{
    fs::{self, File, Metadata},
    io::{self, Read, Seek, SeekFrom},
    path::{Path, PathBuf},
    time::SystemTime,
};

#[derive(Serialize, Deserialize, Eq, PartialEq, Clone, Debug)]
pub(crate) struct Identity {
    #[cfg(unix)]
    device: u64,
    #[cfg(unix)]
    inode: u64,
    birth: Option<SystemTime>,
}

impl Identity {
    pub(super) fn of(meta: &Metadata) -> Result<Self, Error> {
        #[cfg(unix)]
        use std::os::unix::fs::MetadataExt;
        if !meta.is_file() {
            return Err(Error::FileChanged);
        }
        let birth = meta.created().ok();
        #[cfg(not(unix))]
        if birth.is_none() {
            return Err(Error::Unsupported);
        }
        Ok(Self {
            #[cfg(unix)]
            device: meta.dev(),
            #[cfg(unix)]
            inode: meta.ino(),
            birth,
        })
    }

    pub fn inspect(path: &Path) -> Result<Option<Self>, Error> {
        match fs::symlink_metadata(path) {
            Ok(meta) => Self::of(&meta).map(Some),
            Err(err) if err.kind() == io::ErrorKind::NotFound => Ok(None),
            Err(_) => Err(Error::Storage),
        }
    }

    pub fn matches(&self, path: &Path) -> Result<bool, Error> {
        Ok(Self::inspect(path)?.as_ref() == Some(self))
    }
}

pub(crate) struct Synced {
    pub block: Checkpoint,
    pub(super) identity: Identity,
}

pub(crate) fn canonical(path: &Path) -> Result<PathBuf, Error> {
    if !path.is_absolute() || path.to_str().is_none() {
        return Err(Error::InvalidInput);
    }
    let parent = path.parent().ok_or(Error::InvalidInput)?;
    let name = path.file_name().ok_or(Error::InvalidInput)?;
    Ok(parent
        .canonicalize()
        .map_err(|_| Error::Storage)?
        .join(name))
}

impl Checkpoint {
    pub(crate) fn sync(mut self, database: &Identity) -> Result<Synced, Error> {
        self.path = canonical(&self.path)?;
        let identity = Identity::inspect(&self.path)?.ok_or(Error::FileChanged)?;
        if &identity == database {
            return Err(Error::Conflict);
        }
        self.verify(&identity, true)?;
        sync_parent(&self.path)?;
        Ok(Synced {
            block: self,
            identity,
        })
    }

    pub(super) fn verify(&self, identity: &Identity, sync: bool) -> Result<(), Error> {
        if !identity.matches(&self.path)? {
            return Err(Error::FileChanged);
        }
        let mut file = File::open(&self.path).map_err(|_| Error::Storage)?;
        let before = file.metadata().map_err(|_| Error::Storage)?;
        if Identity::of(&before)? != *identity
            || before.len() < self.range.end
            || self.range.is_empty()
        {
            return Err(Error::FileChanged);
        }
        if sync {
            file.sync_all().map_err(|_| Error::Storage)?;
        }
        file.seek(SeekFrom::Start(self.range.start))
            .map_err(|_| Error::Storage)?;
        let mut left = self.range.end - self.range.start;
        let mut digest = Sha256::new();
        let mut buffer = [0u8; 64 * 1024];
        while left > 0 {
            let size = left.min(buffer.len() as u64) as usize;
            file.read_exact(&mut buffer[..size]).map_err(|e| {
                if e.kind() == io::ErrorKind::UnexpectedEof {
                    Error::FileChanged
                } else {
                    Error::Storage
                }
            })?;
            digest.update(&buffer[..size]);
            left -= size as u64;
        }
        let after = file.metadata().map_err(|_| Error::Storage)?;
        let actual: [u8; 32] = digest.finalize().into();
        if actual != self.sha256
            || before.modified().ok() != after.modified().ok()
            || !identity.matches(&self.path)?
        {
            return Err(Error::FileChanged);
        }
        Ok(())
    }
}

pub(super) fn sync_parent(path: &Path) -> Result<(), Error> {
    #[cfg(unix)]
    File::open(path.parent().ok_or(Error::InvalidInput)?)
        .and_then(|dir| dir.sync_all())
        .map_err(|_| Error::Storage)?;
    #[cfg(not(unix))]
    let _ = path;
    Ok(())
}

/// 同文件系统发布。原子创建目标名，不覆盖已有目录项。恢复时允许两端同时指向原文件。
pub(super) fn publish(source: &Path, destination: &Path, identity: &Identity) -> Result<(), Error> {
    if source == destination {
        return Err(Error::Conflict);
    }
    let src = Identity::inspect(source)?;
    let dst = Identity::inspect(destination)?;
    if src.as_ref().is_some_and(|current| current != identity) {
        return Err(Error::FileChanged);
    }
    match dst {
        Some(current) if current != *identity => return Err(Error::Conflict),
        Some(_) => {}
        None if src.is_none() => return Err(Error::FileChanged),
        None => fs::hard_link(source, destination).map_err(|e| {
            if e.kind() == io::ErrorKind::AlreadyExists {
                Error::Conflict
            } else {
                Error::Storage
            }
        })?,
    }
    sync_parent(destination)?;
    if !identity.matches(destination)? {
        return Err(Error::FileChanged);
    }
    if src.is_some() {
        if !identity.matches(source)? {
            return Err(Error::FileChanged);
        }
        fs::remove_file(source).map_err(|_| Error::Storage)?;
    }
    sync_parent(source)
}
