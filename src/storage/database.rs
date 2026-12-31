//! 运行期命令与回执只驻留内存。任务、输入、文件归属与配置在完成时一并提交。
mod files;
mod migration;

use super::{Commit, RecoveredTask, Recovery, Settings, TaskState, progress};
use crate::{
    Error, Scope, TaskId,
    bt::catalog::Import,
    controller::{OperationId, Outcome, SavedLimit},
};
use rusqlite::{Connection, ErrorCode, OpenFlags, params};
use serde::{Serialize, de::DeserializeOwned};
use std::{
    collections::HashMap,
    path::{Path, PathBuf},
    sync::Arc,
    time::Duration,
};

const APPLICATION_ID: i32 = 0x514B444C;
const VERSION: i32 = 11;

#[cfg(test)]
mod tests;

impl From<rusqlite::Error> for Error {
    fn from(error: rusqlite::Error) -> Self {
        if let Some(detail) = error.sqlite_error()
            && matches!(
                detail.code,
                ErrorCode::PermissionDenied
                    | ErrorCode::ConstraintViolation
                    | ErrorCode::ReadOnly
                    | ErrorCode::SystemIoFailure
                    | ErrorCode::DiskFull
                    | ErrorCode::CannotOpen
            )
        {
            super::diagnostics::sqlite(detail);
        }
        match error.sqlite_error_code() {
            Some(ErrorCode::DatabaseBusy | ErrorCode::DatabaseLocked) => Self::Busy,
            Some(ErrorCode::DatabaseCorrupt | ErrorCode::NotADatabase) => Self::InvalidStore,
            _ => Self::Storage,
        }
    }
}

pub(super) fn encode<T: Serialize>(value: &T) -> Result<Vec<u8>, Error> {
    serde_json::to_vec(value).map_err(|_| Error::InvalidInput)
}

pub(super) fn decode<T: DeserializeOwned>(value: Vec<u8>) -> Result<T, Error> {
    serde_json::from_slice(&value).map_err(|_| Error::InvalidStore)
}

/// 仅添加命令有宿主输入或导入元数据，其他命令不需要在数据库层复制一份。
pub(super) struct PendingInput {
    pub info_hash: Option<crate::bt::InfoHash>,
    pub input: Option<Vec<u8>>,
    pub import: Option<Import>,
}

pub(crate) struct Database {
    pub(super) conn: Connection,
    pub(super) namespace: i64,
    pub(super) parts_root: PathBuf,
    pub(super) pending: HashMap<i64, PendingInput>,
    application: bool,
    last_id: i64,
    reserved_until: i64,
}

impl Database {
    /// 应用键统一加前缀，宿主不能覆盖内核配置，即使原始键也叫 kernel/settings。
    pub(crate) fn get_config(&self, key: &str) -> Result<Option<Vec<u8>>, Error> {
        use rusqlite::OptionalExtension;
        if key.is_empty() {
            return Err(Error::InvalidInput);
        }
        Ok(self
            .conn
            .query_row(
                "SELECT value FROM config WHERE key='app/'||?1",
                [key],
                |row| row.get(0),
            )
            .optional()?)
    }

    pub(crate) fn set_config(&self, key: &str, value: Option<Vec<u8>>) -> Result<(), Error> {
        if key.is_empty() {
            return Err(Error::InvalidInput);
        }
        if let Some(value) = value {
            self.conn.execute(
                "INSERT INTO config(key,value) VALUES('app/'||?1,?2)
                 ON CONFLICT(key) DO UPDATE SET value=excluded.value",
                params![key, value],
            )?;
        } else {
            self.conn
                .execute("DELETE FROM config WHERE key='app/'||?1", [key])?;
        }
        Ok(())
    }

    /// 直接借用 SQLite 的快照字节，跳过 Tracker 与 Peer 数组，兼容 v7 字段名。
    pub(crate) fn saved_announce(&self, id: TaskId) -> Result<Option<bool>, Error> {
        #[derive(serde::Deserialize)]
        struct Policy {
            #[serde(alias = "announce")]
            announce_after_complete: bool,
        }
        if id.0 != self.namespace {
            return Err(Error::Missing);
        }
        let mut stmt = self.conn.prepare_cached(
            "SELECT snapshot FROM task_resume WHERE task=?1 AND snapshot IS NOT NULL",
        )?;
        let mut rows = stmt.query([id.1])?;
        let Some(row) = rows.next()? else {
            return Ok(None);
        };
        let bytes = row.get_ref(0)?.as_blob().map_err(|_| Error::InvalidStore)?;
        Ok(serde_json::from_slice::<Policy>(bytes)
            .ok()
            .map(|p| p.announce_after_complete))
    }

    /// 任务恢复数据是协议层生成的快照。固定以任务号作为主键，保留原有外键级联清理。
    pub(crate) fn task_resume(
        &mut self,
        id: TaskId,
        data: Option<Vec<u8>>,
    ) -> Result<Option<Vec<u8>>, Error> {
        use rusqlite::OptionalExtension;
        if id.0 != self.namespace {
            return Err(Error::Missing);
        }
        if let Some(data) = data {
            self.conn.execute(
                "INSERT INTO task_resume(task,snapshot) VALUES(?1,?2)
                ON CONFLICT(task) DO UPDATE SET snapshot=excluded.snapshot",
                params![id.1, data],
            )?;
            Ok(None)
        } else {
            Ok(self
                .conn
                .query_row(
                    "SELECT snapshot FROM task_resume WHERE task=?1 AND snapshot IS NOT NULL",
                    [id.1],
                    |r| r.get(0),
                )
                .optional()?)
        }
    }

    #[cfg(test)]
    pub(super) fn open(path: &Path) -> Result<Self, Error> {
        Self::open_at(path, false)
    }

    /// 与断点写入共用 Store 打开时确定的绝对路径。
    #[cfg(test)]
    pub(super) fn open_at(path: &Path, application: bool) -> Result<Self, Error> {
        Self::open_with_rebind(path, application, None)
    }

    pub(super) fn open_with_rebind(
        path: &Path,
        application: bool,
        rebind: Option<super::RebindInput>,
    ) -> Result<Self, Error> {
        let mut conn = Connection::open_with_flags(
            path,
            OpenFlags::SQLITE_OPEN_CREATE
                | OpenFlags::SQLITE_OPEN_READ_WRITE
                | OpenFlags::SQLITE_OPEN_NOFOLLOW,
        )?;
        conn.busy_timeout(Duration::ZERO)?;
        conn.execute_batch(
            "PRAGMA foreign_keys=ON; PRAGMA trusted_schema=OFF;
            PRAGMA synchronous=FULL; PRAGMA locking_mode=EXCLUSIVE;",
        )?;
        // 独占锁覆盖整个控制器生命周期，拒绝两个控制器同时恢复相同任务。
        let tx = conn.transaction_with_behavior(rusqlite::TransactionBehavior::Exclusive)?;
        let app: i32 = tx.query_row("PRAGMA application_id", [], |r| r.get(0))?;
        let version: i32 = tx.query_row("PRAGMA user_version", [], |r| r.get(0))?;
        if app == 0 {
            if application && version != 0 {
                super::trial::clear_legacy(&tx, version)?;
            } else if version != 0
                || tx.query_row("SELECT EXISTS(SELECT 1 FROM sqlite_schema)", [], |r| {
                    r.get::<_, bool>(0)
                })?
            {
                return Err(Error::InvalidStore);
            }
            tx.execute_batch(include_str!("schema.sql"))?;
            tx.pragma_update(None, "application_id", APPLICATION_ID)?;
            tx.pragma_update(None, "user_version", VERSION)?;
            let namespace: i64 =
                tx.query_row("SELECT (random() & 9223372036854775807) | 1", [], |r| {
                    r.get(0)
                })?;
            tx.execute(
                "INSERT INTO config(key,value,revision) VALUES ('kernel/namespace',?1,0),('kernel/settings',?2,NULL)",
                params![encode(&namespace)?,encode(&Settings::default())?],
            )?;
        } else if app == APPLICATION_ID && matches!(version, 7 | 8) {
            migration::upgrade(&tx, version)?;
            migration::identities(&tx)?;
        } else if app == APPLICATION_ID && version == 9 {
            migration::single_hash(&tx)?;
        } else if app != APPLICATION_ID || !matches!(version, 10 | VERSION) {
            return Err(Error::InvalidStore);
        }
        if app == APPLICATION_ID && (7..VERSION).contains(&version) {
            migration::completion_times(&tx)?;
            tx.pragma_update(None, "user_version", VERSION)?;
        }
        let (raw, last_id): (Vec<u8>, i64) = tx.query_row(
            "SELECT value,revision FROM config WHERE key='kernel/namespace'",
            [],
            |r| Ok((r.get(0)?, r.get(1)?)),
        )?;
        let namespace: i64 = decode(raw)?;
        if namespace <= 0 {
            return Err(Error::InvalidStore);
        }
        let parent = path.parent().ok_or(Error::InvalidInput)?;
        if let Some(rebind) = rebind {
            // application/db/tasks.sqlite3 的根目录已经过规范化。
            let root = parent
                .parent()
                .and_then(Path::parent)
                .ok_or(Error::InvalidInput)?;
            super::sandbox::rebind_tasks(&tx, root, rebind)?;
        }
        tx.commit()?;
        let parts_root = if application {
            parent.parent().ok_or(Error::InvalidInput)?
        } else {
            parent
        }
        .join(".parts");
        Ok(Self {
            conn,
            namespace,
            parts_root,
            pending: HashMap::new(),
            application,
            last_id,
            reserved_until: last_id,
        })
    }

    /// 只持久化已预留编号的上限。进程异常退出可跳号，旧回执不会误指向新任务。
    pub(super) fn allocate_id(&mut self) -> Result<OperationId, Error> {
        let id = self.last_id.checked_add(1).ok_or(Error::IdExhausted)?;
        if id > self.reserved_until {
            let upper = self.last_id.saturating_add(1024);
            self.conn.execute(
                "UPDATE config SET revision=?1 WHERE key='kernel/namespace'",
                [upper],
            )?;
            self.reserved_until = upper;
        }
        self.last_id = id;
        Ok(OperationId(self.namespace, id))
    }

    pub(super) fn write_tasks(conn: &Connection, tasks: &[TaskState]) -> Result<(), Error> {
        let mut stmt = conn.prepare_cached(
            "INSERT INTO tasks(id,state) VALUES (?1,?2)
            ON CONFLICT(id) DO UPDATE SET state=excluded.state WHERE tasks.state<>excluded.state",
        )?;
        for task in tasks {
            if stmt.execute(params![task.id.1, encode(task)?])? == 0 {
                continue;
            }
            Self::ensure_layout(conn, task)?;
        }
        Ok(())
    }

    /// 磁链建档时没有清单，后续绑定与首次提交种子使用同一条路径。
    fn ensure_layout(conn: &Connection, task: &TaskState) -> Result<(), Error> {
        let Some(manifest) = &task.manifest else {
            return Ok(());
        };
        if !conn.query_row(
            "SELECT EXISTS(SELECT 1 FROM task_files WHERE task=?1)",
            [task.id.1],
            |r| r.get::<_, bool>(0),
        )? {
            Self::save_files(conn, task.id, manifest)?;
        }
        if manifest.stream() {
            let length = task.stream_end.map(|s| s.length).or(task.http_length);
            conn.execute(
                "UPDATE task_files SET size=?2 WHERE task=?1 AND size IS NOT ?2",
                params![task.id.1, length.map(u64::to_be_bytes)],
            )?;
        }
        if task.key.protocol == crate::Protocol::Bt {
            let fingerprint = manifest
                .bt_binding
                .as_ref()
                .unwrap_or(&task.key.fingerprint);
            conn.execute(
                "UPDATE tasks SET metadata_id=(SELECT id FROM task_metadata WHERE fingerprint=?2)
                WHERE id=?1 AND metadata_id IS NULL",
                params![task.id.1, fingerprint],
            )?;
        }
        Ok(())
    }

    pub fn save(&mut self, tasks: &[TaskState]) -> Result<(), Error> {
        let tx = self.conn.transaction()?;
        Self::write_tasks(&tx, tasks)?;
        tx.commit()?;
        Ok(())
    }

    pub fn finish(&mut self, c: Commit) -> Result<(), Error> {
        let input = self.pending.remove(&c.id.1);
        let Ok(outcome) = c.result else {
            return Ok(());
        };
        let tx = self.conn.transaction()?;
        Self::write_tasks(&tx, &c.tasks)?;
        if let Outcome::Added(id) = outcome {
            if let Some(input) = input
                && (id.1 == c.id.1
                    || input
                        .import
                        .as_ref()
                        .is_some_and(|meta| meta.preview.is_none()))
            {
                Self::finish_import(&tx, id, &input)?;
            }
            // 磁链绑定沿用原任务号。首次建档与绑定都要在关联元数据后保存可复用的片。
            if !c.reused.is_empty() {
                let bitmap = progress::encode_progress(&tx, id, c.reused)?;
                progress::save(&tx, id, &bitmap)?;
            }
        }
        if let Some(id) = c.remove {
            tx.execute("DELETE FROM tasks WHERE id=?1", [id.1])?;
        }
        if let Some(settings) = c.settings {
            tx.execute(
                "UPDATE config SET value=?1 WHERE key='kernel/settings'",
                [encode(&settings)?],
            )?;
        }
        if let Some((scope, limit)) = c.limit {
            let task = match scope {
                Scope::Task(id, _) => Some(id.1),
                _ => None,
            };
            tx.execute(
                "INSERT INTO config(key,value,task,revision) VALUES ('kernel/limit/'||CAST(?1 AS TEXT),?2,?3,?4)
                 ON CONFLICT(key) DO UPDATE SET revision=excluded.revision,value=excluded.value",
                params![encode(&scope)?,encode(&limit)?, task, c.id.1],
            )?;
        }
        tx.commit()?;
        Ok(())
    }

    fn limits(&self) -> Result<Vec<(Scope, SavedLimit)>, Error> {
        let mut stmt = self
            .conn
            .prepare("SELECT CAST(substr(key,14) AS BLOB),task,revision,value FROM config WHERE key GLOB 'kernel/limit/*'")?;
        let mut rows = stmt.query([])?;
        let mut limits = Vec::new();
        while let Some(row) = rows.next()? {
            let raw: Vec<u8> = row.get(0)?;
            let scope: Scope = decode(raw.clone())?;
            let task = row
                .get::<_, Option<i64>>(1)?
                .map(|seq| TaskId(self.namespace, seq));
            let owner = match scope {
                Scope::Task(id, _) => Some(id),
                _ => None,
            };
            // 主键采用规范编码，防止不同字节表示在下一次写入时产生重复记录。
            if task != owner || encode(&scope)? != raw {
                return Err(Error::InvalidStore);
            }
            limits.push((
                scope,
                SavedLimit {
                    revision: OperationId(self.namespace, row.get(2)?),
                    limit: decode(row.get(3)?)?,
                },
            ));
        }
        Ok(limits)
    }

    /// 打开任务库和重新调度离线目录共用同一快照。读取数据库证据，不访问输出卷。
    pub(crate) fn task_snapshot(
        &mut self,
        mut state: TaskState,
        removing: bool,
    ) -> Result<RecoveredTask, Error> {
        let skip = removing || state.purging;
        let (ranges, managed) = if state.manifest.is_some() {
            let mode = if skip {
                super::units::LayoutCheck::Removing
            } else {
                super::units::LayoutCheck::Snapshot
            };
            let (ranges, disk) = self.check_layout(&mut state, mode)?;
            (ranges, Some(Arc::new(disk)))
        } else {
            (Vec::new(), None)
        };
        Ok(RecoveredTask {
            state,
            ranges,
            managed,
            blocked: None,
        })
    }

    pub(crate) fn stored_state(&self, id: TaskId) -> Result<TaskState, Error> {
        if id.0 != self.namespace {
            return Err(Error::Missing);
        }
        let state = progress::state(&self.conn, id)?;
        if state.id != id {
            return Err(Error::InvalidStore);
        }
        Ok(state)
    }

    pub fn recover(&mut self) -> Result<Recovery, Error> {
        let settings = decode(self.conn.query_row(
            "SELECT value FROM config WHERE key='kernel/settings' ",
            [],
            |r| r.get(0),
        )?)?;
        // 逐行投影，已完成任务一律跳过 Manifest、断点、种子和速率曲线。
        let mut tasks = Vec::new();
        let mut archived = Vec::new();
        let mut metrics = HashMap::new();
        let mut cursor = 0i64;
        loop {
            let before = cursor;
            let batch = {
                let mut stmt = self.conn.prepare_cached(
                    "SELECT t.id,t.state,r.metrics FROM tasks t LEFT JOIN task_resume r ON r.task=t.id
                     WHERE t.id>?1 ORDER BY t.id LIMIT 64")?;
                let mut rows = stmt.query([cursor])?;
                let mut batch = Vec::new();
                while let Some(row) = rows.next()? {
                    cursor = row.get(0)?;
                    let id = TaskId(self.namespace, cursor);
                    let raw = row.get_ref(1)?.as_blob().map_err(|_| Error::InvalidStore)?;
                    let data = row
                        .get_ref(2)?
                        .as_blob_or_null()
                        .map_err(|_| Error::InvalidStore)?;
                    // App 不恢复做种。独立内核有上传和验证请求，仍须恢复授权区间并校验文件归属。
                    if self.application {
                        let header: TaskState<Header> =
                            serde_json::from_slice(raw).map_err(|_| Error::InvalidStore)?;
                        if header.id != id {
                            return Err(Error::InvalidStore);
                        }
                        if let Some(summary) = header.archive()? {
                            archived.push((id, header.key, summary));
                            continue;
                        }
                    }
                    let state: TaskState =
                        serde_json::from_slice(raw).map_err(|_| Error::InvalidStore)?;
                    if state.id != id {
                        return Err(Error::InvalidStore);
                    }
                    if let Some(data) = data {
                        metrics.insert(id, serde_json::from_slice(data).unwrap_or_default());
                    }
                    batch.push(state);
                }
                batch
            };
            if cursor == before {
                break;
            }
            for state in batch {
                tasks.push(super::with_task(state.id, || {
                    self.task_snapshot(state, false)
                })?);
            }
        }
        Ok(Recovery {
            settings,
            limits: self.limits()?,
            tasks,
            metrics,
            archived,
        })
    }
}

#[derive(serde::Deserialize)]
struct Header {
    selected: u64,
    revision: Option<crate::controller::OperationId>,
    bt_binding: Option<String>,
}

impl TaskState<Header> {
    fn archive(&self) -> Result<Option<super::Archived>, Error> {
        use crate::{
            Download, Protocol, Share, Snapshot,
            controller::{TaskRates, TaskView},
        };
        let Some(manifest) = &self.manifest else {
            return Ok(None);
        };
        if !self.completed || self.purging {
            return Ok(None);
        }
        let protocol = self.key.protocol;
        let size = self.stream_end.map_or(self.size, |end| end.length);
        let selected = if protocol == Protocol::Http {
            if self.stream_end.is_none() {
                return Ok(None);
            }
            size
        } else {
            manifest.selected
        };
        let mut task = Snapshot {
            protocol,
            download: Download::Completed,
            completed_at_ms: self.completed_at_ms,
            share: Share::Unsupported,
            policy: self.policy,
            manual_stop: self.manual_stop,
            paused: self.paused,
            deleting: false,
            size,
            selected_size: Some(selected),
            written: selected,
            verified: selected,
            recoverable: selected,
            uploaded: self.uploaded,
            served: self.served,
            shareable: if protocol == Protocol::Http {
                0
            } else {
                selected
            },
        };
        task.share = crate::task::completed_share(&task);
        let fingerprint = manifest
            .bt_binding
            .as_ref()
            .unwrap_or(&self.key.fingerprint);
        Ok(Some(super::Archived {
            explicit_padding: matches!(
                crate::integrity::ProofKind::parse(fingerprint),
                Some(crate::integrity::ProofKind::Sha1)
            ),
            view: TaskView {
                task,
                rates: TaskRates::default(),
                needs_prepare: false,
                recovery_blocked: false,
                priority: self.priority,
                layout_revision: if protocol == Protocol::Bt {
                    manifest.revision
                } else {
                    None
                },
                global_paused: false,
                protocol_paused: false,
            },
        }))
    }
}
