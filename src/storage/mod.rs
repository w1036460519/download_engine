//! 独立 SQLite 任务库。只有控制器提交状态变更，阻塞工作在 Tokio 工作线程之外执行。
mod database;
mod diagnostics;
mod files;
mod layout;
mod managed;
mod manifest;
mod parts;
mod retired;
mod selection;
mod sparse;
mod trial;
mod units;
pub(crate) use diagnostics::with_task;
pub use diagnostics::{StorageEvent, StorageLog, StorageResult};
pub(crate) use layout::Manifest;
pub use layout::{Entry, Layout};
pub use managed::Unit;
pub(crate) use managed::{Managed, StreamEnd};
pub(crate) use trial::trial_database;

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
pub(crate) use files::Identity;
pub(crate) use files::Synced;
pub(crate) use files::canonical as canonical_output;
pub(crate) use manifest::{CheckedFile, Verification};

pub use crate::integrity::Evidence;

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
    /// 只表示本次启动无法完成磁盘复核，不能持久化为用户暂停或丢失进度。
    pub recovery_blocked: bool,
}

/// 文件系统与 SQLite 共用公开的 Storage 错误码。只有明确来自输出文件的
/// I/O 失败才能按任务隔离。数据库、布局和证据错误默认直接向上返回。
enum RecoveryError {
    OutputIo,
    Fatal(Error),
}

impl RecoveryError {
    fn output(error: Error) -> Self {
        match error {
            Error::Storage => Self::OutputIo,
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
            RecoveryError::OutputIo => Self::Storage,
            RecoveryError::Fatal(error) => error,
        }
    }
}

#[derive(Default, Serialize, Deserialize)]
pub(crate) struct Settings {
    pub paused: bool,
    pub protocols: HashSet<Protocol>,
    pub slots: Option<Slots>,
}

pub(crate) struct Record {
    pub id: OperationId,
    pub command: Command,
    pub outcome: Option<Result<Outcome, Error>>,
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

#[derive(Clone)]
pub(crate) struct Store(Arc<Mutex<Database>>);

impl Store {
    pub async fn open(path: PathBuf, keep: usize) -> Result<(Self, Recovery, Identity), Error> {
        tokio::task::spawn_blocking(move || {
            let mut db = Database::open(&path, keep)?;
            let recovery = db.recover()?;
            let identity = Identity::inspect(&path)?.ok_or(Error::Storage)?;
            Ok((Self(Arc::new(Mutex::new(db))), recovery, identity))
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
