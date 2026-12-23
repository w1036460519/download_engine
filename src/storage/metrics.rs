//! 按任务批量保存变化的统计，不覆盖同一行的协议快照及位图。
use super::{
    Database,
    database::{decode, encode},
};
use crate::{
    Error, TaskId,
    controller::{TaskMetrics, metrics::Samples},
};
use rusqlite::params;

impl Database {
    pub(crate) fn load_metrics(&self) -> Result<Samples, Error> {
        let mut stmt = self
            .conn
            .prepare("SELECT task,metrics FROM task_resume WHERE metrics IS NOT NULL")?;
        let mut rows = stmt.query([])?;
        let mut samples = Samples::default();
        while let Some(row) = rows.next()? {
            samples.restore(TaskId(self.namespace, row.get(0)?), decode(row.get(1)?)?);
        }
        Ok(samples)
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
