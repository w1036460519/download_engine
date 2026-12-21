//! 独立试用只接受应用私有目录。旧 App 的 application/db 与偏好设置都不参与查找。
use super::StorageResult;
use crate::Error;
use std::{fs, io, path::PathBuf};

pub(crate) async fn trial_database(root: PathBuf) -> Result<PathBuf, Error> {
    if !root.is_absolute() || root.to_str().is_none() {
        return Err(Error::InvalidInput);
    }
    tokio::task::spawn_blocking(move || {
        let root = root.canonicalize().storage("resolve_root", &root)?;
        let dir = root.join("kernel-trial");
        #[cfg(unix)]
        let created = {
            use std::os::unix::fs::DirBuilderExt;
            fs::DirBuilder::new().mode(0o700).create(&dir)
        };
        #[cfg(not(unix))]
        let created = fs::create_dir(&dir);
        match created {
            Ok(()) => {}
            Err(e) if e.kind() == io::ErrorKind::AlreadyExists => {}
            Err(e) => return Err(e).storage("create_dir", &dir),
        }
        let meta = fs::symlink_metadata(&dir).storage("metadata", &dir)?;
        if !meta.is_dir() || dir.canonicalize().storage("resolve_root", &dir)? != dir {
            return Err(Error::InvalidStore);
        }
        let path = dir.join("tasks.sqlite3");
        match fs::symlink_metadata(&path) {
            Ok(meta) => {
                if !meta.is_file() {
                    return Err(Error::InvalidStore);
                }
                #[cfg(unix)]
                {
                    use std::os::unix::fs::MetadataExt;
                    if meta.nlink() != 1 {
                        return Err(Error::InvalidStore);
                    }
                }
            }
            Err(e) if e.kind() == io::ErrorKind::NotFound => {}
            Err(e) => return Err(e).storage("metadata", &path),
        }
        Ok(path)
    })
    .await
    .map_err(|_| Error::Storage)?
}
