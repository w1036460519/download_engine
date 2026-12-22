//! 文件同步和复核始终在数据库事务外执行。只访问任务明确提供的单个普通文件。
use super::{Checkpoint, StorageResult};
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
        metadata(path)?.as_ref().map(Self::of).transpose()
    }

    pub fn matches(&self, path: &Path) -> Result<bool, Error> {
        Ok(Self::inspect(path)?.as_ref() == Some(self))
    }

    /// 已登记的输出文件复核。只有父目录可达时，文件缺失才足以撤销原有断点。
    /// 卷离线时让恢复流程隔离该任务，保留证据，待下次启动重新核对。
    pub(super) fn checked_metadata(&self, path: &Path) -> Result<Metadata, Error> {
        let meta = match path.symlink_metadata() {
            Err(e) if e.kind() == io::ErrorKind::NotFound => {
                canonical(path)?;
                super::diagnostics::report("metadata", path, &e, None, false);
                return Err(Error::FileChanged);
            }
            other => other.storage("metadata", path)?,
        };
        if Self::of(&meta)? != *self {
            return Err(Error::FileChanged);
        }
        Ok(meta)
    }
}

pub(super) fn metadata(path: &Path) -> Result<Option<Metadata>, Error> {
    match fs::symlink_metadata(path) {
        Err(e) if e.kind() == io::ErrorKind::NotFound => Ok(None),
        other => other.storage("metadata", path).map(Some),
    }
}

pub(super) fn occupied(path: &Path) -> Result<bool, Error> {
    Ok(metadata(path)?.is_some())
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
        .storage("resolve_parent", path)?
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
        identity.checked_metadata(&self.path)?;
        // Windows 的 FlushFileBuffers 要求 GENERIC_WRITE。恢复复核只读即可。
        let mut file = File::options()
            .read(true)
            .write(cfg!(windows) && sync)
            .open(&self.path)
            .storage("open_checkpoint", &self.path)?;
        let before = file.metadata().storage("metadata", &self.path)?;
        if Identity::of(&before)? != *identity
            || before.len() < self.range.end
            || self.range.is_empty()
        {
            return Err(Error::FileChanged);
        }
        if sync {
            file.sync_all().storage("sync_checkpoint", &self.path)?;
        }
        file.seek(SeekFrom::Start(self.range.start)).storage_at(
            "seek",
            &self.path,
            self.range.start,
            0,
        )?;
        let mut left = self.range.end - self.range.start;
        let mut digest = Sha256::new();
        let mut buffer = [0u8; 64 * 1024];
        while left > 0 {
            let size = left.min(buffer.len() as u64) as usize;
            file.read_exact(&mut buffer[..size]).storage_at(
                "read_checkpoint",
                &self.path,
                self.range.end - left,
                size as u64,
            )?;
            digest.update(&buffer[..size]);
            left -= size as u64;
        }
        let after = file.metadata().storage("metadata", &self.path)?;
        let actual: [u8; 32] = digest.finalize().into();
        identity.checked_metadata(&self.path)?;
        if actual != self.sha256 || before.modified().ok() != after.modified().ok() {
            return Err(Error::FileChanged);
        }
        Ok(())
    }
}

pub(super) fn sync_parent(path: &Path) -> Result<(), Error> {
    #[cfg(unix)]
    {
        let dir =
            File::open(path.parent().ok_or(Error::InvalidInput)?).storage("open_parent", path)?;
        directory_sync_result(dir.sync_all(), path)?;
    }
    #[cfg(not(unix))]
    let _ = path;
    Ok(())
}

// 部分挂载卷只支持普通文件同步。仅跳过目录不支持的 fsync。
#[cfg(unix)]
fn directory_sync_result(result: io::Result<()>, path: &Path) -> Result<(), Error> {
    match result {
        Err(e)
            if e.kind() == io::ErrorKind::Unsupported
                || e.raw_os_error().is_some_and(|n| {
                    [libc::EINVAL, libc::ENOTSUP, libc::EOPNOTSUPP].contains(&n)
                }) =>
        {
            super::diagnostics::fallback("sync_parent", path, &e);
            Ok(())
        }
        other => other.storage("sync_parent", path),
    }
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
        None => match fs::hard_link(source, destination) {
            Err(e) if e.kind() == io::ErrorKind::AlreadyExists => return Err(Error::Conflict),
            other => other.storage("publish", destination)?,
        },
    }
    sync_parent(destination)?;
    if !identity.matches(destination)? {
        return Err(Error::FileChanged);
    }
    if src.is_some() {
        if !identity.matches(source)? {
            return Err(Error::FileChanged);
        }
        fs::remove_file(source).storage("remove", source)?;
    }
    sync_parent(source)
}

#[cfg(all(test, unix))]
#[test]
fn only_unsupported_directory_sync_can_fall_back() {
    let log = super::StorageLog::default();
    log.attach_worker();
    let path = Path::new("parent/child");
    for (code, optional) in [
        (libc::EINVAL, true),
        (libc::ENOTSUP, true),
        (libc::EOPNOTSUPP, true),
        (libc::EACCES, false),
        (libc::ENOSPC, false),
        (libc::EIO, false),
    ] {
        let fail = || Err::<(), _>(io::Error::from_raw_os_error(code));
        assert_eq!(directory_sync_result(fail(), path).is_ok(), optional);
        assert_eq!(fail().storage("sync", path), Err(Error::Storage));
        let events = serde_json::to_value(log.drain()).unwrap();
        assert_eq!(events[0]["fallback"], optional);
        assert_eq!(events[1]["fallback"], false);
    }
}
