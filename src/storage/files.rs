//! 文件同步和复核始终在数据库事务外执行。只访问任务明确提供的单个普通文件。
use super::{RecoveryBlock, RecoveryError, StorageResult};
use crate::Error;
#[cfg(unix)]
use std::fs::File;
use std::{
    fs::{self, Metadata},
    io,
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
