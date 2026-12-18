//! 文件系统列表与本机未完成任务的关联。
use super::{
    Manager, SnapshotKind, Status, TaskFileFfi, TaskResult, failed, input, valid_relative,
};
use std::{
    collections::HashMap,
    fs,
    path::{Path, PathBuf},
};

impl Manager {
    /// 只枚举本层实际存在的目录项，保留打开文件时需要的任务信息。
    pub fn get_files(&self, directory: &Path) -> TaskResult<Vec<TaskFileFfi>> {
        if directory.as_os_str().is_empty() {
            return Err(input("目录不能为空"));
        }
        let canonical_directory = fs::canonicalize(directory)
            .inspect_err(|e| crate::logging::io_error("resolve_directory", e))
            .map_err(failed)?;
        // 任务仅用于关联磁盘上的文件，不能让已删除的文件重新出现在列表里。
        let mut task_files = HashMap::new();
        let mut canonical_roots = HashMap::new();
        for task in self.tasks.values().filter(|task| {
            task.client_id == self.config.client_id
                && !matches!(task.status, Status::Completed | Status::Deleting)
        }) {
            if task.directory.as_os_str().is_empty() {
                continue;
            }
            // 同一下载根目录只解析一次，避免每个种子文件都触发磁盘查询。
            let root = canonical_roots
                .entry(&task.directory)
                .or_insert_with(|| fs::canonicalize(&task.directory).ok());
            let Some(root) = root.as_ref() else {
                continue;
            };
            // 先限定下载根目录，再用相对父目录匹配，避免串用其他位置同名文件的状态。
            let Ok(relative) = canonical_directory.strip_prefix(root) else {
                continue;
            };
            for file in &task.files {
                let path = &file.relative_path;
                if path.parent() != Some(relative) || !valid_relative(path) {
                    continue;
                }
                if let Some(name) = path.file_name() {
                    task_files.insert(name, (task, file));
                }
            }
        }

        let mut files = Vec::new();
        for entry in fs::read_dir(directory)
            .inspect_err(|e| crate::logging::io_error("list_directory", e))
            .map_err(failed)?
        {
            let entry = entry.map_err(failed)?;
            let kind = entry.file_type().map_err(failed)?;
            if !kind.is_file() && !kind.is_dir() {
                continue;
            }
            let name = entry.file_name();
            // 隐藏 libtorrent 分片目录，保留同名普通文件。
            if kind.is_dir() && name == ".bt" {
                continue;
            }
            let mut result = match task_files.get(name.as_os_str()).filter(|_| kind.is_file()) {
                Some((task, file)) => task.file_snapshot(file, SnapshotKind::List),
                None => TaskFileFfi {
                    index: None,
                    name: name.to_string_lossy().into_owned(),
                    path: PathBuf::from(&name),
                    full_path: None,
                    size: kind.is_dir().then_some(0),
                    downloaded: None,
                    selected: None,
                    created_at: None,
                    is_directory: kind.is_dir(),
                    task_id: None,
                    segments: None,
                },
            };
            result.full_path = Some(entry.path());
            // 大小与创建时间共用一次查询。目录项在枚举期间消失时不影响其他文件。
            if let Ok(metadata) = entry.metadata() {
                result.size.get_or_insert(metadata.len());
                result.created_at = metadata
                    .created()
                    .ok()
                    .and_then(|t| t.duration_since(std::time::UNIX_EPOCH).ok())
                    .and_then(|d| u64::try_from(d.as_millis()).ok());
            }
            files.push(result);
        }
        Ok(files)
    }
}
