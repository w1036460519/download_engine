//! 启动时批量读取统计，运行时只保存有变化的统计，不覆盖同一行的协议快照及断点。
use super::{
    Database,
    database::{decode, encode},
};
use crate::{Error, TaskId, controller::TaskMetrics};
use rusqlite::OptionalExtension;
use rusqlite::params;

impl Database {
    pub(crate) fn stored_metrics(&self, id: TaskId) -> Result<TaskMetrics, Error> {
        if id.0 != self.namespace {
            return Err(Error::Missing);
        }
        let raw: Option<Vec<u8>> = self
            .conn
            .query_row(
                "SELECT metrics FROM task_resume WHERE task=?1 AND metrics IS NOT NULL",
                [id.1],
                |r| r.get(0),
            )
            .optional()?;
        Ok(raw.and_then(|bytes| decode(bytes).ok()).unwrap_or_default())
    }

    pub(crate) fn save_metrics(&mut self, changes: &[(TaskId, TaskMetrics)]) -> Result<(), Error> {
        let tx = self.conn.transaction()?;
        {
            let mut write = tx.prepare_cached(
                "INSERT INTO task_resume(task,metrics) VALUES(?1,?2)
                 ON CONFLICT(task) DO UPDATE SET metrics=excluded.metrics",
            )?;
            for (id, data) in changes {
                write.execute(params![id.1, encode(data)?])?;
            }
        }
        tx.commit()?;
        Ok(())
    }
}
