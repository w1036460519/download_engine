//! 旧整片文件的删除意图与布局切换一起提交。文件 I/O 不占用写事务，失败后下次启动重试。
use super::{
    Database,
    database::{decode, encode},
    files,
    layout::OwnedFile,
    managed::Stamp,
    parts::parts_stem,
    with_task,
};
use crate::{Error, TaskId};
use rusqlite::{OptionalExtension, Transaction, params};

pub(super) struct RetiredParts {
    task: TaskId,
    file: OwnedFile,
    // 延迟重试时还要拒绝原地覆盖的文件，不能只核对路径和文件编号。
    stamp: Stamp,
}

impl RetiredParts {
    pub fn capture(task: TaskId, file: &OwnedFile) -> Result<Self, Error> {
        Ok(Self {
            task,
            file: file.clone(),
            stamp: file.stamp()?,
        })
    }

    pub fn enqueue(self, tx: &Transaction<'_>) -> Result<(i64, Self), Error> {
        if !self.valid_name() {
            return Err(Error::InvalidStore);
        }
        tx.execute(
            "INSERT INTO retired_parts(task,path,identity,stamp) VALUES(?1,?2,?3,?4)",
            params![
                self.task.1,
                self.file.path.to_str(),
                encode(&self.file.identity)?,
                encode(&self.stamp)?
            ],
        )?;
        Ok((tx.last_insert_rowid(), self))
    }

    /// 只接受本任务生成的默认文件名或冲突时的编号名，拒绝从清理表指定任意输出文件。
    fn valid_name(&self) -> bool {
        let path = &self.file.path;
        if !path.is_absolute() || path.extension().is_none_or(|ext| ext != "parts") {
            return false;
        }
        let Some(stem) = path.file_stem().and_then(|s| s.to_str()) else {
            return false;
        };
        let base = parts_stem(self.task);
        stem == base
            || stem
                .strip_prefix(&base)
                .and_then(|s| s.strip_prefix(" ("))
                .and_then(|s| s.strip_suffix(')'))
                .and_then(|s| s.parse::<std::num::NonZeroU32>().ok())
                .is_some_and(|i| stem == format!("{base} ({i})"))
    }

    fn unlink(&self) -> Result<(), Error> {
        // 父目录不可达时不能将整个挂载卷离线当作文件已删除。
        if files::canonical(&self.file.path)? != self.file.path {
            return Err(Error::FileChanged);
        }
        if !files::occupied(&self.file.path)? {
            // 上次可能已删除，但在目录同步或清理凭据提交前退出。
            return files::sync_parent(&self.file.path);
        }
        if self.file.stamp()? != self.stamp {
            return Err(Error::FileChanged);
        }
        self.file.unlink()
    }

    fn retry(&self, db: &Database, row: i64) -> Result<(), Error> {
        if self.task.0 != db.namespace || self.task.1 <= 0 || !self.valid_name() {
            return Err(Error::InvalidStore);
        }
        // 同一路径或同一身份（包括其他硬链接）已被认领时，永久撤销本次删除授权。
        let claimed: bool = db.conn.query_row(
            "SELECT EXISTS(SELECT 1 FROM files WHERE path=?1 OR identity=?2) OR
                    EXISTS(SELECT 1 FROM layout_claims WHERE path=?1 OR identity=?2)",
            params![self.file.path.to_str(), encode(&self.file.identity)?],
            |r| r.get(0),
        )?;
        let result = if claimed {
            Err(Error::Conflict)
        } else {
            with_task(self.task, || self.unlink())
        };
        match result {
            Ok(()) => {}
            Err(Error::Conflict | Error::FileChanged) => {
                crate::bt::bt_log!("parts.cleanup_revoked task={}", self.task.1);
            }
            Err(_) => {
                crate::bt::bt_log!("parts.cleanup_pending task={}", self.task.1);
                return Ok(());
            }
        }
        db.conn
            .execute("DELETE FROM retired_parts WHERE id=?1", [row])?;
        Ok(())
    }
}

impl Database {
    /// 事务已经成功，清理错误不能导致调用者回滚新布局的文件。
    pub(super) fn clean_retired_parts(&self, pending: Option<(i64, RetiredParts)>) {
        if let Some((row, file)) = pending
            && file.retry(self, row).is_err()
        {
            crate::bt::bt_log!("parts.cleanup_pending task={}", file.task.1);
        }
    }

    /// 每条记录每次启动最多尝试一次。逐行释放语句后再操作文件，单项失败不阻塞后续清理。
    pub(super) fn retry_retired_parts(&self) -> Result<(), Error> {
        let mut last = 0;
        let mut next = self.conn.prepare(
            "SELECT id,task,path,identity,stamp FROM retired_parts WHERE id>?1 ORDER BY id LIMIT 1",
        )?;
        while let Some((row, task, path, identity, stamp)) = next
            .query_row([last], |r| {
                Ok((
                    r.get(0)?,
                    r.get(1)?,
                    r.get::<_, String>(2)?,
                    r.get(3)?,
                    r.get(4)?,
                ))
            })
            .optional()?
        {
            let retired = RetiredParts {
                task: TaskId(self.namespace, task),
                file: OwnedFile {
                    path: path.into(),
                    identity: decode(identity)?,
                },
                stamp: decode(stamp)?,
            };
            retired.retry(self, row)?;
            last = row;
        }
        Ok(())
    }
}
