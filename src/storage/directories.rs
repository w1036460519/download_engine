//! 只有首次布局时独占创建并登记的根才能整树清理。禁止从共同父目录猜测归属。
use super::{
    Database, Layout, Manifest, StorageResult,
    database::{decode, encode},
    files,
    layout::OwnedFile,
};
use crate::{Error, TaskId};
use rusqlite::{Connection, OptionalExtension, params};
use std::{
    collections::{HashMap, HashSet},
    fs, io,
    path::{Path, PathBuf},
};

/// 改选可首次进入此前未选中的目录。只在独占任务根内建目录，失败时仅撤回本次创建的空目录。
#[derive(Default)]
pub(super) struct SelectionDirectories {
    created: Vec<PathBuf>,
}

impl SelectionDirectories {
    pub(super) fn prepare(
        &mut self,
        conn: &Connection,
        id: TaskId,
        outputs: &[Option<PathBuf>],
    ) -> Result<Option<Vec<u8>>, Error> {
        let Some((root, raw)): Option<(String, Vec<u8>)> = conn
            .query_row(
                "SELECT root,paths FROM tasks WHERE id=?1 AND root IS NOT NULL",
                [id.1],
                |r| Ok((r.get(0)?, r.get(1)?)),
            )
            .optional()?
        else {
            // 直接由内核调用方授权的布局可以有多个根。沿用原有显式授权行为。
            return Ok(None);
        };
        let root = PathBuf::from(root);
        let mut registered: Vec<PathBuf> = decode(raw)?;
        if !root.is_absolute() || root.file_name().is_none() || registered.first() != Some(&root) {
            return Err(Error::InvalidStore);
        }
        if root.canonicalize().storage("resolve_directory", &root)? != root
            || !files::metadata(&root)?.is_some_and(|m| m.is_dir())
        {
            return Err(Error::FileChanged);
        }
        let mut checked = HashSet::new();
        let owned = registered.iter().collect::<HashSet<_>>();
        for file in outputs.iter().flatten() {
            let parent = file.parent().ok_or(Error::InvalidInput)?;
            let mut path = root.clone();
            for segment in parent
                .strip_prefix(&root)
                .map_err(|_| Error::Conflict)?
                .components()
            {
                let std::path::Component::Normal(name) = segment else {
                    return Err(Error::InvalidInput);
                };
                path.push(name);
                if !checked.insert(path.clone()) {
                    continue;
                }
                if !owned.contains(&path) {
                    // 已存在的外部目录不登记，也不向其中写入。
                    match fs::create_dir(&path) {
                        Err(e) if e.kind() == io::ErrorKind::AlreadyExists => {
                            return Err(Error::Conflict);
                        }
                        other => other.storage("create_output_directory", &path)?,
                    }
                    self.created.push(path.clone());
                }
                if !files::metadata(&path)?.is_some_and(|m| m.is_dir())
                    || path.canonicalize().storage("resolve_directory", &path)? != path
                {
                    return Err(Error::FileChanged);
                }
            }
        }
        if self.created.is_empty() {
            return Ok(None);
        }
        registered.extend_from_slice(&self.created);
        encode(&registered).map(Some)
    }

    pub(super) fn rollback(self) {
        for path in self.created.iter().rev() {
            remove_empty(path);
        }
    }
}

impl Database {
    pub(crate) fn register_directories(
        &mut self,
        id: TaskId,
        manifest: &Manifest,
        paths: Vec<PathBuf>,
    ) -> Result<(), Error> {
        if id.0 != self.namespace || !matches!(manifest.layout, Layout::Torrent { .. }) {
            return Err(Error::InvalidInput);
        }
        let root = paths.first().ok_or(Error::InvalidInput)?;
        if !root.is_absolute() || root.file_name().is_none() {
            return Err(Error::InvalidInput);
        }
        // 顶层必须是所有真实输出共同的祖先。只接受确实用于本次建档的各级目录。
        let mut expected = HashSet::new();
        for file in manifest.files() {
            let parent = file.path.parent().ok_or(Error::InvalidInput)?;
            if !parent.starts_with(root) {
                return Err(Error::Conflict);
            }
            for dir in parent.ancestors() {
                if !expected.insert(dir) || dir == root {
                    break;
                }
            }
        }
        if expected.len() != paths.len()
            || !paths.iter().all(|path| expected.remove(path.as_path()))
        {
            return Err(Error::Conflict);
        }
        let changed = self.conn.execute(
            "UPDATE tasks SET root=?2,paths=?3 WHERE id=?1 AND root IS NULL",
            params![
                id.1,
                root.to_str().ok_or(Error::InvalidInput)?,
                encode(&paths)?
            ],
        )?;
        if changed != 1 {
            return Err(Error::Conflict);
        }
        Ok(())
    }

    // 仅新建布局需要这一步。改选和恢复继续使用原来的任务根。
    pub(super) fn check_new_output(&self, path: &Path) -> Result<(), Error> {
        let mut stmt = self
            .conn
            .prepare_cached("SELECT EXISTS(SELECT 1 FROM tasks WHERE root=?1)")?;
        for parent in path.ancestors().skip(1) {
            if stmt.query_row([parent.to_str().ok_or(Error::InvalidInput)?], |r| {
                r.get::<_, bool>(0)
            })? {
                // 父目录已被独占时，尝试同目录的下一个编号也无法解决冲突。
                return Err(Error::Blocked);
            }
        }
        self.free_path(path)
    }
}

/// 每个 BT 任务至多一个独占根。单文件、未登记根的布局只清理文件本身。
pub(crate) struct Cleanup {
    files: Vec<OwnedFile>,
    directories: Vec<PathBuf>,
}

impl Cleanup {
    pub(super) fn plan(
        conn: &Connection,
        id: TaskId,
        files: Vec<OwnedFile>,
    ) -> Result<Self, Error> {
        let registered: Option<(String, Vec<u8>)> = conn
            .query_row(
                "SELECT root,paths FROM tasks WHERE id=?1 AND root IS NOT NULL",
                [id.1],
                |r| Ok((r.get(0)?, r.get(1)?)),
            )
            .optional()?;
        let mut directories = Vec::new();
        if let Some((root, raw)) = registered {
            let root = Path::new(&root);
            let paths: Vec<PathBuf> = decode(raw)?;
            if root.is_absolute()
                && root.file_name().is_some()
                && paths.first().map(PathBuf::as_path) == Some(root)
            {
                // 原始登记和当前清单交叉核对。改选后仍保留的文件和 .parts 同样计算。
                let mut ancestors = HashSet::new();
                for file in &files {
                    for dir in file.path.ancestors().skip(1) {
                        if !dir.starts_with(root) || !ancestors.insert(dir) {
                            break;
                        }
                    }
                }
                directories = paths
                    .into_iter()
                    .filter(|p| ancestors.remove(p.as_path()))
                    .collect();
            }
        }
        Ok(Self { files, directories })
    }

    /// 在后台作业中遍历受管树，叶子逐项核验，同一目录只同步一次。
    /// 不先扫描再 remove_dir_all。即使清理途中用户新增条目，原子的空目录删除也会保留它。
    pub fn run(self) {
        let mut groups: HashMap<&Path, Option<&Path>> = self
            .directories
            .iter()
            .map(|dir| (dir.as_path(), None))
            .collect();
        for file in &self.files {
            match file.remove_entry() {
                Ok(true) => {
                    if let Some(dirty) = file.path.parent().and_then(|dir| groups.get_mut(dir)) {
                        *dirty = Some(&file.path);
                    } else {
                        let _ = files::sync_parent(&file.path);
                    }
                }
                Err(Error::FileChanged | Error::InvalidInput) => unsafe_path(&file.path),
                _ => {} // 已不存在，或 I/O 错误已在源头记录。
            }
        }
        // 登记顺序是先父后子。未受管文件、链接和清理失败的条目都能阻止移除所属目录。
        for dir in self.directories.iter().rev() {
            if let Some(path) = groups[dir.as_path()] {
                let _ = files::sync_parent(path);
            }
            remove_empty(dir);
        }
    }
}

fn unsafe_path(path: &Path) {
    super::diagnostics::report(
        "remove_unsafe_path",
        path,
        &io::ErrorKind::InvalidInput.into(),
        None,
        false,
    );
}

fn remove_empty(path: &Path) {
    let Ok(Some(meta)) = files::metadata(path) else {
        return;
    };
    if !meta.is_dir() {
        return unsafe_path(path);
    }
    match path.canonicalize() {
        Ok(actual) if actual == path => {}
        Ok(_) => return unsafe_path(path),
        Err(error) if error.kind() == io::ErrorKind::NotFound => return,
        Err(error) => {
            super::diagnostics::report("resolve_directory", path, &error, None, false);
            return;
        }
    }
    if let Err(e) = fs::remove_dir(path)
        && !matches!(
            e.kind(),
            io::ErrorKind::NotFound | io::ErrorKind::DirectoryNotEmpty
        )
    {
        let _ = Err::<(), _>(e).storage("remove_empty_directory", path);
    }
}

#[cfg(all(test, unix))]
#[test]
fn inaccessible_directory_logs_once_and_cleanup_continues() {
    use std::os::unix::fs::PermissionsExt;
    let dir = tempfile::tempdir().unwrap();
    let root = dir.path().canonicalize().unwrap();
    let accessible = root.join("accessible");
    let locked = root.join("locked");
    let nested = locked.join("child");
    fs::create_dir(&accessible).unwrap();
    fs::create_dir_all(&nested).unwrap();
    let permissions = locked.metadata().unwrap().permissions();
    fs::set_permissions(&locked, fs::Permissions::from_mode(0o000)).unwrap();
    // 特权进程可能仍能访问目录。
    if nested.symlink_metadata().is_ok() {
        fs::set_permissions(&locked, permissions).unwrap();
        return;
    }
    let log = super::StorageLog::default();
    log.attach_worker();
    remove_empty(&nested);
    remove_empty(&accessible);
    fs::set_permissions(&locked, permissions).unwrap();
    let events = serde_json::to_value(log.drain()).unwrap();
    assert_eq!(events.as_array().unwrap().len(), 1);
    assert_eq!(events[0]["kind"], "PermissionDenied");
    assert!(!events.to_string().contains("locked"));
    assert!(nested.exists());
    assert!(!accessible.exists());
}
