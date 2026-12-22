//! 持久化只传递用户意图和可靠进度，运行凭证、在途分享和带宽余额不跨重启。
use super::*;
use crate::storage::{RecoveredTask, RecoveryBlock, TaskState};

impl Engine {
    pub(crate) fn needs_prepare(&self, id: TaskId) -> bool {
        self.tasks.get(&id).is_some_and(|t| t.needs_prepare)
    }

    pub(crate) fn block_checkpoints(
        &mut self,
        id: TaskId,
        reason: RecoveryBlock,
    ) -> Result<(), Error> {
        let task = self.task_mut(id)?;
        let completed = task.progress.lock().unwrap().completed_size.is_some();
        task.deferred_completion = Some((reason, completed));
        self.invalidate_file(id)
    }

    pub(crate) fn directory_unavailable(&self, id: TaskId) -> bool {
        self.tasks.get(&id).is_some_and(|t| {
            !t.deleting
                && matches!(
                    t.deferred_completion,
                    Some((RecoveryBlock::DirectoryUnavailable, _))
                )
        })
    }

    /// 只重建调度前的状态。调度器必须重新确认目录和文件，才能签发读写凭证。
    pub(crate) fn retry_directory(
        &mut self,
        id: TaskId,
        snapshot: RecoveredTask,
    ) -> Result<(), Error> {
        if !self.directory_unavailable(id) {
            return Err(Error::Storage);
        }
        self.end_selection(id, Some(snapshot))?;
        self.task_mut(id)?.needs_prepare = true;
        Ok(())
    }

    pub(crate) fn prepared(&mut self, id: TaskId) -> Result<(), Error> {
        self.task_mut(id)?.needs_prepare = false;
        Ok(())
    }

    pub(crate) fn changed_uploads(&self) -> Vec<TaskId> {
        self.tasks
            .iter()
            .filter_map(|(&id, t)| {
                let mut p = t.progress.lock().unwrap();
                (std::mem::take(&mut p.upload_dirty) || p.since.is_some()).then_some(id)
            })
            .collect()
    }

    pub(crate) fn invalidate_file(&mut self, id: TaskId) -> Result<(), Error> {
        let task = self.task_mut(id)?;
        task.stop();
        task.verified = Ranges::default();
        task.verified_by_part = Box::default();
        task.authorized = Ranges::default();
        task.stream_end = None;
        task.http_length = None;
        let mut p = task.progress.lock().unwrap();
        p.completed_size = None;
        p.service(false);
        task.durable = Ranges::default();
        Ok(())
    }

    pub(crate) fn ids(&self) -> Vec<TaskId> {
        let mut ids: Vec<_> = self.tasks.keys().copied().collect();
        ids.sort_unstable_by_key(|id| id.1);
        ids
    }

    pub(crate) fn save_task(&self, id: TaskId, priority: u8) -> Result<TaskState, Error> {
        let t = self.tasks.get(&id).ok_or(Error::Missing)?;
        let p = t.progress.lock().unwrap();
        Ok(TaskState {
            manifest: t.managed.as_ref().map(|disk| disk.manifest.clone()),
            stream_end: t.stream_end,
            http_length: t.http_length,
            purging: t.purging,
            id,
            key: t.key.clone(),
            size: t.size,
            paused: t.paused,
            priority,
            manual_stop: t.manual_stop,
            policy: p.policy,
            uploaded: p.uploaded,
            served: p.elapsed(),
            completed: t
                .deferred_completion
                .map_or(p.completed_size.is_some(), |(_, completed)| completed),
        })
    }

    pub(crate) fn restore(&mut self, recovered: RecoveredTask) -> Result<(), Error> {
        let s = recovered.state;
        if self.keys.contains_key(&s.key) || self.tasks.contains_key(&s.id) {
            return Err(Error::InvalidStore);
        }
        self.add_with_id(s.key, s.size, s.paused, Some(s.id))?;
        let t = self.task_mut(s.id)?;
        t.manual_stop = s.manual_stop;
        t.deferred_completion = recovered.blocked.map(|reason| (reason, s.completed));
        t.needs_prepare = recovered.managed.is_some() || !recovered.ranges.is_empty();
        t.managed = recovered.managed;
        t.stream_end = s.stream_end;
        t.http_length = s.http_length;
        t.purging = s.purging;
        t.deleting = s.purging;
        for range in recovered.ranges {
            t.accept_unit(range);
        }
        let mut p = t.progress.lock().unwrap();
        p.policy = s.policy;
        p.uploaded = s.uploaded;
        p.served = s.served;
        if recovered.blocked.is_none()
            && s.completed
            && Some(t.durable.bytes) == t.selected_size()
            && !s.purging
        {
            p.completed_size = t.selected_size();
        }
        Ok(())
    }

    pub(crate) fn check_checkpoint(
        &mut self,
        run: &Run,
        range: &Range<u64>,
    ) -> Result<Protocol, Error> {
        let t = self.current_download(run)?;
        if range.is_empty() || range.end > t.http_length.unwrap_or(t.size) {
            return Err(Error::InvalidInput);
        }
        Ok(t.key.protocol)
    }

    // 只在首个可分享范围提交时通知调用方，避免每片都唤醒全部发现会话。
    pub(crate) fn synced(&mut self, run: &Run, range: Range<u64>) -> Result<bool, Error> {
        let t = self.current_download(run)?;
        let was_empty = t.authorized.bytes == 0;
        let before = t.durable.bytes;
        t.accept_unit(range);
        if before != t.durable.bytes {
            run.events.publish();
        }
        Ok(was_empty && t.authorized.bytes != 0)
    }

    pub(crate) fn begin_finalize(&mut self, id: TaskId) -> Result<(), Error> {
        let t = self.task_mut(id)?;
        t.require_recovery()?;
        if t.managed
            .as_ref()
            .is_some_and(|d| d.manifest.single().is_none())
        {
            return Err(Error::Unsupported);
        }
        if t.progress.lock().unwrap().completed_size.is_some() {
            return Err(Error::Completed);
        }
        if (t.size == 0 && t.managed.is_none()) || t.durable.bytes != t.size {
            return Err(Error::NotVerified);
        }
        t.finalizing = true;
        t.stop();
        Ok(())
    }

    pub(crate) fn end_finalize(
        &mut self,
        id: TaskId,
        dest: Option<std::path::PathBuf>,
    ) -> Result<(), Error> {
        let t = self.task_mut(id)?;
        t.finalizing = false;
        if let Some(path) = dest {
            if let Some(old) = &t.managed {
                t.managed = Some(Arc::new(old.relocated(path)?));
            }
            Self::mark_complete(t);
        }
        Ok(())
    }
}
