//! 启动时批量读取统计，运行时只保存有变化的统计，不覆盖同一行的协议快照及断点。
use super::{
    Database,
    database::{decode, encode},
};
use crate::{Error, TaskId, controller::TaskMetrics};
use rusqlite::params;
use std::collections::HashMap;

impl Database {
    pub(super) fn load_metrics(&self) -> Result<HashMap<TaskId, TaskMetrics>, Error> {
        let mut stmt = self
            .conn
            .prepare("SELECT task,metrics FROM task_resume WHERE metrics IS NOT NULL")?;
        let mut rows = stmt.query([])?;
        let mut metrics = HashMap::new();
        while let Some(row) = rows.next()? {
            metrics.insert(TaskId(self.namespace, row.get(0)?), decode(row.get(1)?)?);
        }
        Ok(metrics)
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
