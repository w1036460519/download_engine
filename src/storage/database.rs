//! 操作先落库再返回受理回执。任务变更和最终回执在同一短事务中提交。
use super::{Commit, Record, RecoveredTask, Recovery, Settings, TaskState};
use crate::{
    Error, Scope, TaskId,
    controller::{Command, OperationId, SavedLimit},
};
use rusqlite::{Connection, ErrorCode, OpenFlags, params};
use serde::{Serialize, de::DeserializeOwned};
use std::{collections::HashSet, path::Path, sync::Arc, time::Duration};

const APPLICATION_ID: i32 = 0x514B444C;
// 只接受当前版本。已有库在校验通过前不得建表、修改数据或触碰任务输出。
const VERSION: i32 = 7;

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

pub(crate) struct Database {
    pub(super) conn: Connection,
    pub(super) namespace: i64,
    keep: i64,
}

impl Database {
    pub(crate) fn tracker_resume(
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
                "INSERT INTO tracker_resume(task,snapshot) VALUES(?1,?2)
                ON CONFLICT(task) DO UPDATE SET snapshot=excluded.snapshot",
                params![id.1, data],
            )?;
            Ok(None)
        } else {
            Ok(self
                .conn
                .query_row(
                    "SELECT snapshot FROM tracker_resume WHERE task=?1",
                    [id.1],
                    |r| r.get(0),
                )
                .optional()?)
        }
    }

    #[cfg(test)]
    pub(super) fn open(path: &Path, keep: usize) -> Result<Self, Error> {
        Self::open_at(path, keep, false)
    }

    /// 与断点写入共用 Store 打开时确定的绝对路径。
    pub(super) fn open_at(path: &Path, keep: usize, application: bool) -> Result<Self, Error> {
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
            tx.execute(
                "INSERT INTO kernel(singleton,namespace,settings)
                 VALUES (1, (random() & 9223372036854775807) | 1,?1)",
                [encode(&Settings::default())?],
            )?;
        } else if app != APPLICATION_ID || version != VERSION {
            return Err(Error::InvalidStore);
        }
        let namespace =
            tx.query_row("SELECT namespace FROM kernel WHERE singleton=1", [], |r| {
                r.get(0)
            })?;
        tx.commit()?;
        Ok(Self {
            conn,
            namespace,
            keep: i64::try_from(keep).map_err(|_| Error::InvalidInput)?,
        })
    }

    pub(super) fn write_tasks(conn: &Connection, tasks: &[TaskState]) -> Result<(), Error> {
        let mut stmt = conn.prepare_cached(
            "INSERT INTO tasks(id,state) VALUES (?1,?2)
            ON CONFLICT(id) DO UPDATE SET state=excluded.state WHERE tasks.state<>excluded.state",
        )?;
        for t in tasks {
            stmt.execute(params![t.id.1, encode(t)?])?;
            if let Some(file) = t.manifest.as_ref().and_then(|m| m.single()) {
                conn.execute(
                    "INSERT INTO files(task,path) VALUES(?1,?2)
                    ON CONFLICT(task) DO NOTHING",
                    params![t.id.1, file.path.to_str().ok_or(Error::InvalidInput)?],
                )?;
            }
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
        let tx = self.conn.transaction()?;
        Self::write_tasks(&tx, &c.tasks)?;
        if let Ok(crate::controller::Outcome::Added(id)) = c.result
            && (id.1 == c.id.1
                || tx.query_row(
                    "SELECT EXISTS(SELECT 1 FROM staged_layouts WHERE operation=?1)",
                    [c.id.1],
                    |row| row.get::<_, bool>(0),
                )?)
            && let Some(manifest) = c.tasks.first().and_then(|t| t.manifest.as_ref())
            && manifest.single().is_none()
        {
            let mut insert = tx.prepare("INSERT INTO layout_claims(task,path) VALUES(?1,?2)")?;
            for file in manifest.files() {
                insert.execute(params![
                    id.1,
                    file.path.to_str().ok_or(Error::InvalidInput)?
                ])?;
            }
        }
        if matches!(c.result, Ok(crate::controller::Outcome::Added(_)) | Err(_)) {
            Self::finish_import(&tx, c.id, c.result)?;
            // 只有首次创建才接收来源。重复添加、绑定磁链和失败命令均不得覆盖原来源。
            if matches!(c.result, Ok(crate::controller::Outcome::Added(id)) if id.1 == c.id.1) {
                tx.execute("UPDATE task_inputs SET task=?1,operation=NULL,initial_policy=NULL WHERE operation=?1", [c.id.1])?;
            } else {
                tx.execute("DELETE FROM task_inputs WHERE operation=?1", [c.id.1])?;
            }
        }
        if let Some(id) = c.remove {
            tx.execute("DELETE FROM tasks WHERE id=?1", [id.1])?;
        }
        if let Some(settings) = c.settings {
            tx.execute("UPDATE kernel SET settings=?1", [encode(&settings)?])?;
        }
        if let Some((scope, limit)) = c.limit {
            let task = match scope {
                Scope::Task(id, _) => Some(id.1),
                _ => None,
            };
            tx.execute(
                "INSERT INTO body_limits(scope,task,revision,setting) VALUES (?1,?2,?3,?4)
                 ON CONFLICT(scope) DO UPDATE SET revision=excluded.revision, setting=excluded.setting",
                params![encode(&scope)?, task, c.id.1, encode(&limit)?],
            )?;
        }
        tx.execute("UPDATE kernel SET finished=finished+1", [])?;
        let updated = tx.execute(
            "UPDATE operations SET outcome=?1,finished=(SELECT finished FROM kernel)
            WHERE id=?2 AND outcome IS NULL",
            params![encode(&c.result)?, c.id.1],
        )?;
        if updated != 1 {
            return Err(Error::InvalidStore);
        }
        tx.execute("DELETE FROM staged_layouts WHERE operation=?1", [c.id.1])?;
        tx.execute(
            "DELETE FROM operations WHERE finished <= (SELECT finished FROM kernel)-?1",
            [self.keep],
        )?;
        tx.commit()?;
        Ok(())
    }

    fn records(&self) -> Result<Vec<Record>, Error> {
        self.conn.execute(
            "DELETE FROM operations WHERE finished <= (SELECT finished FROM kernel)-?1",
            [self.keep],
        )?;
        let mut stmt = self.conn.prepare(
            "SELECT id,command,outcome,initial_policy FROM operations
             LEFT JOIN task_inputs ON operation=id
             ORDER BY finished IS NULL, finished, id",
        )?;
        let mut rows = stmt.query([])?;
        let mut records = Vec::new();
        while let Some(row) = rows.next()? {
            records.push(Record {
                id: OperationId(self.namespace, row.get(0)?),
                command: decode(row.get(1)?)?,
                outcome: row.get::<_, Option<Vec<u8>>>(2)?.map(decode).transpose()?,
                initial_policy: row.get::<_, Option<Vec<u8>>>(3)?.map(decode).transpose()?,
            });
        }
        Ok(records)
    }

    fn limits(&self) -> Result<Vec<(Scope, SavedLimit)>, Error> {
        let mut stmt = self
            .conn
            .prepare("SELECT scope, task, revision, setting FROM body_limits")?;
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
        } else if skip {
            (Vec::new(), None)
        } else {
            (self.checkpoint_ranges(&state)?, None)
        };
        Ok(RecoveredTask {
            state,
            ranges,
            managed,
            blocked: None,
        })
    }

    pub fn recover(&mut self) -> Result<Recovery, Error> {
        self.recover_moves(None)?;
        let settings = decode(
            self.conn
                .query_row("SELECT settings FROM kernel", [], |r| r.get(0))?,
        )?;
        let records = self.records()?;
        let removing: HashSet<_> = records
            .iter()
            .filter_map(|r| match r.command {
                Command::Remove(id) | Command::Purge(id) if r.outcome.is_none() => Some(id),
                _ => None,
            })
            .collect();
        let encoded = self
            .conn
            .prepare("SELECT id,state FROM tasks ORDER BY id")?
            .query_map([], |r| Ok((r.get::<_, i64>(0)?, r.get::<_, Vec<u8>>(1)?)))?
            .collect::<Result<Vec<_>, _>>()?;
        let mut tasks = Vec::with_capacity(encoded.len());
        for (seq, raw) in encoded {
            let state: TaskState = decode(raw)?;
            if state.id != TaskId(self.namespace, seq) {
                return Err(Error::InvalidStore);
            }
            // 上次已受理删除的任务不再授权内容，清理命令按原操作号接续。
            let skip = removing.contains(&state.id);
            tasks.push(super::with_task(state.id, || {
                self.task_snapshot(state, skip)
            })?);
        }
        Ok(Recovery {
            settings,
            limits: self.limits()?,
            tasks,
            records,
        })
    }
}
