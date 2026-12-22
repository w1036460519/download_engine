//! 文件同步和复核始终在数据库事务外执行。只访问任务明确提供的单个普通文件。
use super::{Checkpoint, RecoveryBlock, RecoveryError, StorageResult};
use crate::Error;
use sha2::{Digest, Sha256};
use std::{
    fs::{self, File, Metadata},
    io::{self, Read, Seek, SeekFrom},
    path::{Path, PathBuf},
};

/// 只允许读写登记路径下的普通文件。卷离线时保留断点，避免将整卷不可达当作文件丢失。
pub(super) fn checked_metadata(path: &Path) -> Result<Metadata, Error> {
    match path.symlink_metadata() {
        Ok(meta) if meta.is_file() => Ok(meta),
        Ok(_) => Err(Error::FileChanged),
        Err(e) if e.kind() == io::ErrorKind::NotFound => {
            canonical(path)?;
            super::diagnostics::report("metadata", path, &e, None, false);
            Err(Error::FileChanged)
        }
        Err(e) => Err(e).storage("metadata", path),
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
}

pub(crate) fn canonical(path: &Path) -> Result<PathBuf, Error> {
    Ok(resolve_parent(path)?)
}

/// 在映射为公共 Storage 错误前区分暂时不可达的父目录与其它路径错误。
pub(super) fn resolve_parent(path: &Path) -> Result<PathBuf, RecoveryError> {
    if !path.is_absolute() || path.to_str().is_none() {
        return Err(Error::InvalidInput.into());
    }
    let parent = path.parent().ok_or(Error::InvalidInput)?;
    let name = path.file_name().ok_or(Error::InvalidInput)?;
    let root = parent.canonicalize().map_err(|e| {
        super::diagnostics::report("resolve_parent", path, &e, None, false);
        let reason = match e.kind() {
            io::ErrorKind::NotFound
            | io::ErrorKind::PermissionDenied
            | io::ErrorKind::NotConnected
            | io::ErrorKind::NetworkUnreachable
            | io::ErrorKind::HostUnreachable
            | io::ErrorKind::TimedOut => RecoveryBlock::DirectoryUnavailable,
            _ => RecoveryBlock::Output,
        };
        RecoveryError::Blocked(reason)
    })?;
    Ok(root.join(name))
}

impl Checkpoint {
    pub(crate) fn sync(mut self, database: &Path) -> Result<Synced, Error> {
        self.path = canonical(&self.path)?;
        if self.path == database {
            return Err(Error::Conflict);
        }
        self.verify(true)?;
        sync_parent(&self.path)?;
        Ok(Synced { block: self })
    }

    pub(super) fn verify(&self, sync: bool) -> Result<(), Error> {
        checked_metadata(&self.path)?;
        // Windows 的 FlushFileBuffers 要求 GENERIC_WRITE。恢复复核只读即可。
        let mut file = File::options()
            .read(true)
            .write(cfg!(windows) && sync)
            .open(&self.path)
            .storage("open_checkpoint", &self.path)?;
        let before = file.metadata().storage("metadata", &self.path)?;
        if !before.is_file() || before.len() < self.range.end || self.range.is_empty() {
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
        let after = checked_metadata(&self.path)?;
        let actual: [u8; 32] = digest.finalize().into();
        if actual != self.sha256
            || before.len() != after.len()
            || before.modified().ok() != after.modified().ok()
        {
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

/// 独占创建目标名。两端都存在的中断发布由恢复流程先按内容复核。
pub(super) fn publish(source: &Path, destination: &Path) -> Result<(), Error> {
    checked_metadata(source)?;
    match fs::hard_link(source, destination) {
        Err(e) if e.kind() == io::ErrorKind::AlreadyExists => return Err(Error::Conflict),
        other => other.storage("publish", destination)?,
    }
    finish_publish(source, destination)
}

pub(super) fn finish_publish(source: &Path, destination: &Path) -> Result<(), Error> {
    sync_parent(destination)?;
    checked_metadata(destination)?;
    checked_metadata(source)?;
    fs::remove_file(source).storage("remove", source)?;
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
