//! 数据库加载、来源绑定和 Resume 只改变内存状态。真正调度任务时才访问它的输出目录。
use super::{Change, Error, Target, TaskId, Worker};

impl Worker {
    /// 由串行控制器消费一次待准备标记，避免并发的多个 Peer 重建同一份账本。
    pub(super) async fn prepare_task(&mut self, id: TaskId) -> Result<(), Error> {
        let snapshot = self.engine.snapshot(id)?;
        if snapshot.deleting {
            return Err(Error::Deleting);
        }
        if snapshot.paused || self.scheduler.gates.blocked(snapshot.protocol) || !self.online {
            return Err(Error::Paused);
        }
        if self.engine.recovery_blocked(id)? {
            return Err(Error::Storage);
        }
        self.activate(id).await?;
        if !self.engine.needs_prepare(id) {
            return Ok(());
        }
        if self.scheduler.active(Target::Task(id), false) {
            return Err(Error::Draining);
        }
        self.prepare_files(id).await
    }

    pub(super) async fn prepare_files(&mut self, id: TaskId) -> Result<(), Error> {
        if !self.engine.needs_prepare(id) {
            return Ok(());
        }
        let saved = self.saved(id)?;
        let change = Change::State(Target::Task(id));
        if let Some(old) = self.engine.current_disk(id).cloned() {
            let recovered = self
                .database(change, move |db| {
                    // 存在性检查仅在调度准备时执行。冷启动或缺文件时从已提交进度重建。
                    if matches!(old.files_present(), Ok(true)) {
                        return Ok(None);
                    }
                    db.resume_layout(saved).map(Some)
                })
                .await?;
            if let Some(recovered) = recovered {
                if recovered.state.key.protocol == crate::Protocol::Ed2k {
                    self.engine
                        .ed2k
                        .recheck(id, recovered.state.size, &recovered.ranges);
                }
                self.engine.end_selection(id, Some(recovered))?;
            }
        }
        self.engine.prepared(id)?;
        self.refresh_service();
        self.updates.send_replace(());
        self.engine.events.publish();
        if self.engine.recovery_blocked(id)? {
            return Err(Error::Storage);
        }
        Ok(())
    }
}
