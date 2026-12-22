//! 独立 SQLite 任务库。只有控制器提交状态变更，阻塞工作在 Tokio 工作线程之外执行。
mod catalog;
mod database;
mod diagnostics;
mod directories;
mod files;
mod layout;
mod managed;
mod manifest;
mod missing;
mod parts;
mod selection;
mod sparse;
mod trial;
mod units;
pub(crate) use diagnostics::with_task;
pub use diagnostics::{StorageEvent, StorageLog, StorageResult};
pub(crate) use layout::Manifest;
pub use layout::{Entry, Layout, OutputKind, numbered_output};
pub use managed::Unit;
pub(crate) use managed::{Managed, StreamEnd};

use crate::{
    Error, Protocol, SharePolicy, TaskId, TaskKey,
    controller::{Command, OperationId, Outcome, Slots},
};
use serde::{Deserialize, Serialize};
use std::{
    collections::HashSet,
    ops::Range,
    path::PathBuf,
    sync::{Arc, Mutex},
};

pub(crate) use database::Database;
pub(crate) use files::Synced;
pub(crate) use manifest::{CheckedFile, Verification};

pub use crate::integrity::Evidence;

/// 仅在本机文件操作前查询，包含已取消选择但尚由任务管理的文件与整片文件。
/// 对查询项建立索引，避免将完整任务清单或其他用户路径传回宿主。
pub(crate) fn owned_paths(engine: &crate::Engine, paths: &[PathBuf]) -> Vec<bool> {
    use std::collections::HashSet;
    let mut pending: HashSet<_> = paths.iter().map(PathBuf::as_path).collect();
    for id in engine.ids() {
        let Some(disk) = engine.current_disk(id) else {
            continue;
        };
        for owned in disk.manifest.claims() {
            for ancestor in owned.path.ancestors() {
                pending.remove(ancestor);
            }
            if pending.is_empty() {
                return vec![true; paths.len()];
            }
        }
    }
    paths
        .iter()
        .map(|path| !pending.contains(path.as_path()))
        .collect()
}

/// 创建时必须能解析父目录。保留请求的文件名。
pub(crate) async fn canonical_output(output: PathBuf) -> Result<PathBuf, Error> {
    tokio::task::spawn_blocking(move || files::canonical(&output))
        .await
        .map_err(|_| Error::Storage)?
}

/// 仅在按请求路径未命中时查找别名。卷已移走视为没有别名，权限和设备错误向上传递。
pub(crate) async fn lookup_output_alias(output: PathBuf) -> Result<Option<PathBuf>, Error> {
    tokio::task::spawn_blocking(move || {
        let parent = output.parent().ok_or(Error::InvalidInput)?;
        let name = output.file_name().ok_or(Error::InvalidInput)?;
        match parent.canonicalize() {
            Ok(path) => Ok(Some(path.join(name))),
            Err(e) if e.kind() == std::io::ErrorKind::NotFound => {
                // Windows 的 canonicalize 返回扩展路径，宿主的已解析路径可能仍使用普通前缀。
                #[cfg(windows)]
                {
                    use std::path::{Component, Prefix};
                    let path = output
                        .to_str()
                        .ok_or(Error::InvalidInput)?
                        .replace('/', "\\");
                    match output.components().next() {
                        Some(Component::Prefix(p)) if matches!(p.kind(), Prefix::Disk(_)) => {
                            return Ok(Some(PathBuf::from(format!(r"\\?\{path}"))));
                        }
                        Some(Component::Prefix(p)) if matches!(p.kind(), Prefix::UNC(..)) => {
                            return Ok(Some(PathBuf::from(format!(r"\\?\UNC\{}", &path[2..]))));
                        }
                        _ => {}
                    }
                }
                Ok(None)
            }
            Err(e) => Err(e).storage("resolve_parent", &output),
        }
    })
    .await
    .map_err(|_| Error::Storage)?
}

/// 单文件的一段校验结果。提交前调用方须阻止对应区间被重写，直到同步回执返回。
#[derive(Debug, Clone, Eq, PartialEq, Serialize, Deserialize)]
pub struct Checkpoint {
    pub path: PathBuf,      // 已写入的普通文件的绝对路径
    pub range: Range<u64>,  // 任务与文件中相同的半开区间
    pub sha256: [u8; 32],   // 通过协议校验时计算的本地区间摘要
    pub evidence: Evidence, // 续传和重校验所需的协议依据
}

#[derive(Serialize, Deserialize)]
pub(crate) struct TaskState {
    pub id: TaskId,
    pub key: TaskKey,
    pub size: u64,
    pub paused: bool,
    pub priority: u8,
    pub manual_stop: bool,
    pub policy: SharePolicy,
    pub uploaded: u128,
    #[serde(default)]
    pub served: std::time::Duration,
    pub completed: bool,
    #[serde(default)]
    pub manifest: Option<Manifest>,
    #[serde(default)]
    pub stream_end: Option<StreamEnd>,
    #[serde(default)]
    pub http_length: Option<u64>, // 已确认的表示总长度，未知长度流为 None
    #[serde(default)]
    pub purging: bool,
}

pub(crate) struct RecoveredTask {
    pub state: TaskState,
    pub ranges: Vec<Range<u64>>,
    pub managed: Option<Arc<Managed>>,
    /// 只表示任务调度或运行时无法安全访问输出，不能持久化为用户暂停或丢失进度。
    pub blocked: Option<RecoveryBlock>,
}

/// 只有父目录暂时不可达时，显式继续才可重新排队。其它异常仍需隔离。
#[derive(Clone, Copy, PartialEq, Eq)]
pub(crate) enum RecoveryBlock {
    DirectoryUnavailable,
    Output,
}

/// 文件系统与 SQLite 共用公开的 Storage 错误码。只有明确来自输出文件的
/// I/O 失败才能按任务隔离。数据库、布局和证据错误默认直接向上返回。
pub(crate) enum RecoveryError {
    Blocked(RecoveryBlock),
    Fatal(Error),
}

impl RecoveryError {
    fn output(error: Error) -> Self {
        match error {
            Error::Storage => Self::Blocked(RecoveryBlock::Output),
            _ => Self::Fatal(error),
        }
    }
}

impl From<Error> for RecoveryError {
    fn from(error: Error) -> Self {
        Self::Fatal(error)
    }
}

impl From<rusqlite::Error> for RecoveryError {
    fn from(error: rusqlite::Error) -> Self {
        Self::Fatal(error.into())
    }
}

impl From<RecoveryError> for Error {
    fn from(error: RecoveryError) -> Self {
        match error {
            RecoveryError::Blocked(_) => Self::Storage,
            RecoveryError::Fatal(error) => error,
        }
    }
}

#[derive(Default, Serialize, Deserialize)]
pub(crate) struct Settings {
    #[serde(default)]
    pub sharing_disabled: bool,
    pub paused: bool,
    pub protocols: HashSet<Protocol>,
    pub slots: Option<Slots>,
}

pub(crate) struct Record {
    pub id: OperationId,
    pub command: Command,
    pub outcome: Option<Result<Outcome, Error>>,
    pub initial_policy: Option<SharePolicy>,
}

pub(crate) struct Recovery {
    pub settings: Settings,
    pub limits: Vec<(crate::Scope, crate::controller::SavedLimit)>,
    pub tasks: Vec<RecoveredTask>,
    pub records: Vec<Record>,
}

pub(crate) struct Commit {
    pub id: OperationId,
    pub result: Result<Outcome, Error>,
    pub tasks: Vec<TaskState>,
    pub remove: Option<TaskId>,
    pub settings: Option<Settings>,
    pub limit: Option<(crate::Scope, crate::Limit)>,
}

/// 只有应用固定位置允许替换已确认的旧引擎库。显式路径始终拒绝未知版本。
pub(crate) enum StorePath {
    Application(PathBuf),
    Explicit(PathBuf),
}

#[derive(Clone)]
pub(crate) struct Store(Arc<Mutex<Database>>);

impl Store {
    pub async fn open(
        location: StorePath,
        keep: usize,
    ) -> Result<(Self, Recovery, Arc<std::path::Path>), Error> {
        tokio::task::spawn_blocking(move || {
            let (database_path, application) = match location {
                StorePath::Application(root) => (trial::application_database(&root)?, true),
                StorePath::Explicit(path) => (files::canonical(&path)?, false),
            };
            let mut db = Database::open_at(&database_path, keep, application)?;
            let recovery = db.recover()?;
            Ok((
                Self(Arc::new(Mutex::new(db))),
                recovery,
                database_path.into(),
            ))
        })
        .await
        .map_err(|_| Error::Storage)?
    }

    /// SQLite 连接仅由单写者使用。即使外层任务取消，阻塞调用也保持数据库所有权至事务退出。
    pub async fn call<T: Send + 'static>(
        &self,
        f: impl FnOnce(&mut Database) -> Result<T, Error> + Send + 'static,
    ) -> Result<T, Error> {
        let db = self.0.clone();
        tokio::task::spawn_blocking(move || {
            let mut guard = db.lock().map_err(|_| Error::Storage)?;
            f(&mut guard)
        })
        .await
        .map_err(|_| Error::Storage)?
    }
}
