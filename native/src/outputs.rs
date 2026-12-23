//! 首次添加、绑定按完整文件树分配顶层名称。改选、恢复沿用已提交的路径。
use download_kernel::{
    Error,
    controller::Management,
    storage::{OutputKind, StorageResult, numbered_output},
};
use std::{
    collections::HashSet,
    fs, io,
    path::{Component, Path, PathBuf},
    sync::Arc,
};
use tokio::task::spawn_blocking;

/// 非填充文件按原顺序映射。目录已独占创建，文件交给内核建档时独占创建。
pub struct Allocation {
    pub outputs: Vec<Option<PathBuf>>,
    pub(crate) created: Vec<PathBuf>,
}

impl Allocation {
    /// 仅在确认建档失败时调用。回执不明时保留现场，不递归删除目录中的内容。
    pub async fn rollback(self) {
        if !self.created.is_empty() {
            let _ = spawn_blocking(move || rollback(&self.created)).await;
        }
    }
}

fn check_directory(path: &Path) -> Result<(), Error> {
    let metadata = path.symlink_metadata().storage("output_directory", path)?;
    if !metadata.is_dir() || path.canonicalize().storage("resolve_parent", path)? != path {
        return Err(Error::FileChanged);
    }
    Ok(())
}

fn rollback(created: &[PathBuf]) {
    for path in created.iter().rev() {
        if check_directory(path).is_err() {
            continue;
        }
        if let Err(error) = fs::remove_dir(path)
            && !matches!(
                error.kind(),
                io::ErrorKind::NotFound | io::ErrorKind::DirectoryNotEmpty
            )
        {
            let _ = Err::<(), _>(error).storage("rollback_directory", path);
        }
    }
}

#[derive(Clone, Copy, PartialEq, Eq)]
enum Mode {
    File,
    Root,
    Wrap,
}

struct Plan {
    directory: PathBuf,
    name: String,
    mode: Mode,
    files: Vec<Vec<String>>,
    selected: Vec<bool>,
}

// 按所有目标平台都能表示的单段名称校验，包括未选项。内部路径不做替换或静默裁剪。
fn valid(name: &str) -> bool {
    if name.is_empty()
        || name.len() > 255
        || name.ends_with(['.', ' '])
        || name.contains(['/', '\\', ':', '<', '>', '"', '|', '?', '*'])
        || name.chars().any(char::is_control)
    {
        return false;
    }
    let base = name
        .split('.')
        .next()
        .unwrap_or_default()
        .trim_end()
        .to_ascii_uppercase();
    !matches!(
        base.as_str(),
        "CON" | "PRN" | "AUX" | "NUL" | "CONIN$" | "CONOUT$"
    ) && !base
        .strip_prefix("COM")
        .or_else(|| base.strip_prefix("LPT"))
        .is_some_and(|s| {
            matches!(
                s,
                "1" | "2" | "3" | "4" | "5" | "6" | "7" | "8" | "9" | "¹" | "²" | "³"
            )
        })
}

/// 导入种子和切换磁链目录使用相同的父目录检查，旧任务仍在时先拒绝非法路径。
pub(crate) fn checked_parent(directory: PathBuf) -> Result<PathBuf, Error> {
    if !directory.is_absolute() || directory.components().any(|c| c == Component::ParentDir) {
        return Err(Error::InvalidInput);
    }
    // 从外到内核对，避免先穿过上级链接去访问更深的目录。
    let ancestors: Vec<_> = directory
        .ancestors()
        .filter(|p| p.file_name().is_some())
        .collect();
    for path in ancestors.into_iter().rev() {
        if !path
            .symlink_metadata()
            .storage("output_parent", path)?
            .is_dir()
        {
            return Err(Error::InvalidInput);
        }
    }
    let directory = directory
        .canonicalize()
        .storage("resolve_parent", &directory)?;
    Ok(directory)
}

impl Plan {
    fn new(
        directory: PathBuf,
        files: Vec<Vec<String>>,
        name: String,
        selected: Vec<bool>,
    ) -> Result<Self, Error> {
        if files.len() != selected.len()
            || !selected.contains(&true)
            || files
                .iter()
                .any(|p| p.is_empty() || p.iter().any(|s| !valid(s)))
        {
            return Err(Error::InvalidInput);
        }
        // 排序引用，不改变文件 ID 顺序。同名及文件作为另一条路径的父目录都无法表示。
        let mut paths: Vec<_> = files.iter().collect();
        paths.sort_unstable();
        if paths.windows(2).any(|pair| pair[1].starts_with(pair[0])) {
            return Err(Error::Conflict);
        }
        let first = &files[0][0];
        let (mode, name) = if files.len() == 1 && files[0].len() == 1 {
            (Mode::File, first.clone())
        } else if files.iter().all(|p| p.len() > 1 && p[0] == *first) {
            (Mode::Root, first.clone())
        } else if valid(&name) {
            (Mode::Wrap, name)
        } else {
            return Err(Error::InvalidInput);
        };
        let directory = checked_parent(directory)?;
        Ok(Self {
            directory,
            name,
            mode,
            files,
            selected,
        })
    }

    fn candidate(&self, n: u32) -> Result<PathBuf, Error> {
        let kind = if self.mode == Mode::File {
            OutputKind::File
        } else {
            OutputKind::Directory
        };
        numbered_output(&self.directory.join(&self.name), n, kind)
    }

    // 仅顶层占用返回 None 继续编号。目录内部的冲突必须回滚并报告。
    fn reserve(&self, root: PathBuf) -> Result<Option<Allocation>, Error> {
        // 查询任务归属期间用户可能移动了父目录，实际占用前复核。
        check_directory(&self.directory)?;
        if self.mode == Mode::File {
            return match root.symlink_metadata() {
                Ok(_) => Ok(None),
                Err(e) if e.kind() == io::ErrorKind::NotFound => Ok(Some(Allocation {
                    outputs: vec![Some(root)],
                    created: Vec::new(),
                })),
                Err(e) => Err(e).storage("output_metadata", &root),
            };
        }
        match fs::create_dir(&root) {
            Err(e) if e.kind() == io::ErrorKind::AlreadyExists => return Ok(None),
            result => result.storage("create_output_root", &root)?,
        }
        let mut created = vec![root.clone()];
        match self.expand(&root, &mut created) {
            Ok(outputs) => Ok(Some(Allocation { outputs, created })),
            Err(error) => {
                rollback(&created);
                Err(error)
            }
        }
    }

    fn expand(
        &self,
        root: &Path,
        created: &mut Vec<PathBuf>,
    ) -> Result<Vec<Option<PathBuf>>, Error> {
        let mut parents = HashSet::new();
        let mut outputs = Vec::with_capacity(self.files.len());
        for (file, selected) in self.files.iter().zip(&self.selected) {
            if !selected {
                outputs.push(None);
                continue;
            }
            let mut path = root.to_owned();
            let (leaf, dirs) = file.split_last().ok_or(Error::InvalidInput)?;
            for part in &dirs[usize::from(self.mode == Mode::Root)..] {
                path.push(part);
                if parents.insert(path.clone()) {
                    check_directory(path.parent().ok_or(Error::InvalidInput)?)?;
                    match fs::create_dir(&path) {
                        Err(e) if e.kind() == io::ErrorKind::AlreadyExists => {
                            return Err(Error::Conflict);
                        }
                        result => result.storage("create_output_directory", &path)?,
                    }
                    created.push(path.clone());
                }
            }
            outputs.push(Some(path.join(leaf)));
        }
        Ok(outputs)
    }
}

/// 从已登记输出取回实际根名（含冲突编号）。即使本次取消所有原选项，也不另分配根。
pub(crate) fn reselect(
    directory: PathBuf,
    files: Vec<Vec<String>>,
    selected: Vec<bool>,
    current: Vec<Option<PathBuf>>,
) -> Result<Vec<Option<PathBuf>>, Error> {
    let plan = Plan::new(directory, files, "BT".to_owned(), selected)?;
    if current.len() != plan.files.len() || plan.mode == Mode::File {
        return Err(Error::InvalidStore);
    }
    let first = current.iter().flatten().next().ok_or(Error::InvalidStore)?;
    let relative = first
        .strip_prefix(&plan.directory)
        .map_err(|_| Error::FileChanged)?;
    let Some(Component::Normal(name)) = relative.components().next() else {
        return Err(Error::InvalidStore);
    };
    let root = plan.directory.join(name);
    check_directory(&root)?;
    let skip = usize::from(plan.mode == Mode::Root);
    plan.files
        .iter()
        .zip(plan.selected)
        .zip(current)
        .map(|((parts, selected), old)| {
            let path = root.join(parts[skip..].iter().collect::<PathBuf>());
            if old.is_some_and(|p| p != path) {
                return Err(Error::FileChanged);
            }
            Ok(selected.then_some(path))
        })
        .collect()
}

pub async fn torrent(
    management: Management,
    directory: PathBuf,
    files: Vec<Vec<String>>,
    name: String,
    selected: Vec<bool>,
) -> Result<Allocation, Error> {
    let plan = spawn_blocking(move || Plan::new(directory, files, name, selected).map(Arc::new))
        .await
        .map_err(|_| Error::Storage)??;
    // 批量查编号名。即使磁盘文件被移走，也不能占用仍在任务清单中的根。
    let mut numbers = 0..=u32::MAX;
    loop {
        let candidates: Vec<_> = numbers
            .by_ref()
            .take(32)
            .map_while(|n| plan.candidate(n).ok())
            .collect();
        if candidates.is_empty() {
            return Err(Error::InvalidInput);
        }
        let owned = management.owned_paths(candidates.clone()).await?;
        let plan = plan.clone();
        let result = spawn_blocking(move || {
            for (path, claimed) in candidates.into_iter().zip(owned) {
                if !claimed && let Some(allocation) = plan.reserve(path)? {
                    return Ok(Some(allocation));
                }
            }
            Ok::<_, Error>(None)
        })
        .await
        .map_err(|_| Error::Storage)??;
        if let Some(allocation) = result {
            return Ok(allocation);
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use download_kernel::{EngineHandle, Protocol, TaskKey, controller::Command, storage::Layout};

    fn files(paths: &[&str]) -> Vec<Vec<String>> {
        paths
            .iter()
            .map(|p| p.split('/').map(str::to_owned).collect())
            .collect()
    }

    fn plan(root: &Path, paths: &[&str]) -> Result<Plan, Error> {
        Plan::new(
            root.to_owned(),
            files(paths),
            "合集".into(),
            vec![true; paths.len()],
        )
    }

    #[test]
    fn rejects_invalid_or_conflicting_entries_including_unselected_files() {
        let dir = tempfile::tempdir().unwrap();
        let root = dir.path().canonicalize().unwrap();
        for bad in [
            "",
            ".",
            "..",
            "NUL.txt",
            "com1",
            "aux.foo",
            "trailing.",
            "a ",
            "a:b",
            "a\\b",
            "a*b",
            "a\u{0}b",
        ] {
            assert!(matches!(
                Plan::new(
                    root.clone(),
                    files(&["good", bad]),
                    "合集".into(),
                    vec![true, false]
                ),
                Err(Error::InvalidInput)
            ));
        }
        assert!(matches!(plan(&root, &["a", "a"]), Err(Error::Conflict)));
        assert!(matches!(plan(&root, &["a/b", "a"]), Err(Error::Conflict)));
        assert!(matches!(plan(&root, &[]), Err(Error::InvalidInput)));
        assert!(matches!(
            Plan::new(root.clone(), files(&["a"]), "合集".into(), vec![false]),
            Err(Error::InvalidInput)
        ));
        assert_eq!(fs::read_dir(root).unwrap().count(), 0);
    }

    #[test]
    fn file_suffix_and_directory_numbering_are_distinct_and_utf8_safe() {
        let dir = tempfile::tempdir().unwrap();
        let root = dir.path().canonicalize().unwrap();
        for (source, expected) in [
            ("a.tar.gz", "a.tar（1）.gz"),
            (".env", ".env（1）"),
            ("剧集.2025/第一季/01.mkv", "剧集.2025（1）"),
            ("readme", "readme（1）"),
        ] {
            let p = plan(&root, &[source]).unwrap();
            assert_eq!(p.candidate(1).unwrap(), root.join(expected));
        }
        let p = plan(&root, &[&format!("{}.txt", "文".repeat(83))]).unwrap();
        let path = p.candidate(25).unwrap();
        let name = path.file_name().unwrap().to_str().unwrap();
        assert!(name.len() <= 255 && name.ends_with("（25）.txt"));
    }

    #[tokio::test]
    async fn full_tree_selects_the_root_but_only_requested_directories_are_created() {
        let dir = tempfile::tempdir().unwrap();
        let root = dir.path().canonicalize().unwrap();
        let p = plan(&root, &["剧集/一/01", "剧集/一/02", "剧集/二/03"]).unwrap();
        let allocated = p.reserve(p.candidate(0).unwrap()).unwrap().unwrap();
        assert_eq!(allocated.outputs[0], Some(root.join("剧集/一/01")));
        assert!(root.join("剧集/一").is_dir());
        assert!(!root.join("剧集/一/01").exists());
        assert!(p.reserve(p.candidate(0).unwrap()).unwrap().is_none());
        fs::write(root.join("剧集/一/foreign"), b"keep").unwrap();
        allocated.rollback().await;
        assert!(!root.join("剧集/二").exists());
        assert_eq!(fs::read(root.join("剧集/一/foreign")).unwrap(), b"keep");

        let p = Plan::new(
            root.clone(),
            files(&["视频/1", "字幕/2", "说明"]),
            "合集".into(),
            vec![true, false, false],
        )
        .unwrap();
        let allocated = p.reserve(p.candidate(0).unwrap()).unwrap().unwrap();
        assert_eq!(
            allocated.outputs,
            vec![Some(root.join("合集/视频/1")), None, None]
        );
        assert!(root.join("合集/视频").is_dir());
        assert!(!root.join("合集/字幕").exists());
        allocated.rollback().await;
        assert!(!root.join("合集").exists());
    }

    #[cfg(unix)]
    #[test]
    fn symlinks_cannot_supply_a_parent_or_redirect_rollback() {
        use std::os::unix::fs::symlink;
        let dir = tempfile::tempdir().unwrap();
        let root = dir.path().canonicalize().unwrap();
        fs::create_dir(root.join("real")).unwrap();
        symlink(root.join("real"), root.join("alias")).unwrap();
        assert!(matches!(
            plan(&root.join("alias"), &["file"]),
            Err(Error::InvalidInput)
        ));
        let p = plan(&root, &["alias/file"]).unwrap();
        assert!(p.reserve(p.candidate(0).unwrap()).unwrap().is_none());

        let p = plan(&root.join("real"), &["data/file"]).unwrap();
        fs::rename(root.join("real"), root.join("other")).unwrap();
        symlink(root.join("other"), root.join("real")).unwrap();
        assert!(matches!(
            p.reserve(p.candidate(0).unwrap()),
            Err(Error::FileChanged)
        ));
        assert!(!root.join("other/data").exists());

        let p = plan(&root, &["root/nested/file"]).unwrap();
        let allocated = p.reserve(p.candidate(0).unwrap()).unwrap().unwrap();
        fs::rename(root.join("root"), root.join("moved")).unwrap();
        symlink(root.join("moved"), root.join("root")).unwrap();
        rollback(&allocated.created);
        assert!(root.join("moved/nested").is_dir());
        assert!(root.join("root").is_symlink());
    }

    #[tokio::test]
    async fn numbered_candidates_respect_disk_entries_and_live_claims_after_a_move() {
        let dir = tempfile::tempdir().unwrap();
        let root = dir.path().canonicalize().unwrap();
        let config = serde_json::json!({
            "auth_token":"0".repeat(64), "client_id":"outputs", "document_path":root,
            "loopback_only":true, "start_offline":true,
        });
        let (_, settings) =
            crate::config::Settings::parse(&serde_json::to_vec(&config).unwrap()).unwrap();
        let (h, worker) = EngineHandle::open(
            settings.runtime().unwrap().controller,
            root.join("tasks.db"),
        )
        .await
        .unwrap();
        let output = root.join("a.bin");
        h.submit(Command::AddLayout {
            key: TaskKey {
                protocol: Protocol::Http,
                fingerprint: "source".into(),
                destination: "a".into(),
            },
            layout: Layout::Stream(output.clone()),
            paused: true,
        })
        .await
        .unwrap()
        .wait()
        .await
        .unwrap();
        fs::rename(output, root.join("moved")).unwrap();
        for i in 1..=34 {
            fs::create_dir(root.join(format!("a（{i}）.bin"))).unwrap();
        }
        let next = torrent(
            h.management(),
            root.clone(),
            files(&["a.bin"]),
            "unused".into(),
            vec![true],
        )
        .await
        .unwrap();
        assert_eq!(next.outputs, vec![Some(root.join("a（35）.bin"))]);
        assert!(!root.join("a（35）.bin").exists());
        fs::create_dir(root.join("剧集")).unwrap();
        let allocated = torrent(
            h.management(),
            root.clone(),
            files(&["剧集/一/01"]),
            "unused".into(),
            vec![true],
        )
        .await
        .unwrap();
        assert_eq!(allocated.outputs, vec![Some(root.join("剧集（1）/一/01"))]);
        allocated.rollback().await;
        assert!(root.join("剧集").is_dir());
        assert!(!root.join("剧集（1）").exists());
        h.shutdown().await.unwrap();
        worker.await.unwrap();
    }
}
