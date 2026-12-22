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
        if self.activate_deferred(|p| p.command.target() == Some(Target::Task(id))) {
            self.advance_commands().await?;
            if self
                .pending
                .iter()
                .any(|p| p.command.target() == Some(Target::Task(id)))
            {
                return Err(Error::Draining);
            }
        }
        if self.engine.recovery_blocked(id)? {
            return Err(Error::Storage);
        }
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
        let mut saved = self.saved(id)?;
        let change = Change::State(Target::Task(id));
        if let Some(old) = self.engine.current_disk(id).cloned() {
            let recovered = self
                .database(change, move |db| {
                    // 同一会话内文件未变时保留在途写入收尾留下的账本。时间/长度变化只更新
                    // 运行期基线，不据此清除进度，更不会触发全文件读取。
                    if old.check_versions().is_ok() {
                        return Ok(None);
                    }
                    db.prepare_move(&mut saved)?;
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
        } else {
            let result = self
                .database(change, move |db| {
                    db.prepare_move(&mut saved)?;
                    Ok(db.prepare_checkpoints(saved))
                })
                .await?;
            match result {
                Ok(true) => {}
                Ok(false) => self.engine.invalidate_file(id)?,
                Err(crate::storage::RecoveryError::Blocked(reason)) => {
                    self.engine.block_checkpoints(id, reason)?
                }
                Err(crate::storage::RecoveryError::Fatal(error)) => return Err(error),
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
