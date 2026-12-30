//! 持久化只传递用户意图和可靠进度，运行凭证、在途分享和带宽余额不跨重启。
use super::*;
use crate::storage::{RecoveredTask, RecoveryBlock, TaskState};

pub(crate) fn share_target(
    policy: SharePolicy,
    size: u64,
    uploaded: u128,
    served: std::time::Duration,
) -> bool {
    Progress {
        policy,
        completed_size: Some(size),
        uploaded,
        served,
        ..Default::default()
    }
    .reached()
}

/// 已归档任务暂不自动做种。保留原策略和用户的停止标记，避免启动时修改持久化意图。
pub(crate) fn completed_share(task: &Snapshot) -> Share {
    if task.protocol == Protocol::Http {
        Share::Unsupported
    } else if task.manual_stop {
        Share::Stopped
    } else if share_target(
        task.policy,
        task.selected_size.unwrap_or(0),
        task.uploaded,
        task.served,
    ) {
        Share::TargetReached
    } else if task.paused {
        Share::Paused
    } else {
        Share::Stopped
    }
}

impl Engine {
    /// 仅在已提交的终态且没有读写凭证时释放文件、区间和调度状态。
    pub(crate) fn release_completed(
        &mut self,
        id: TaskId,
        mut view: crate::controller::TaskView,
    ) -> bool {
        let Some(task) = self.tasks.get(&id) else {
            return false;
        };
        let Some(disk) = task.managed.as_ref() else {
            return false;
        };
        if task.deleting
            || task.down.busy()
            || task.up.busy()
            || task.deferred_completion.is_some()
            || view.task.download != Download::Completed
            || !matches!(
                view.task.share,
                Share::Unsupported | Share::TargetReached | Share::Stopped | Share::Paused
            )
            || (view.task.protocol == Protocol::Bt && view.layout_revision.is_none())
        {
            return false;
        }
        view.needs_prepare = false;
        view.rates.download_rate = 0;
        view.rates.upload_rate = 0;
        view.task.share = completed_share(&view.task);
        let explicit_padding = disk.explicit_padding();
        self.tasks.remove(&id);
        self.archived.insert(
            id,
            crate::storage::Archived {
                view,
                explicit_padding,
            },
        );
        true
    }

    pub(crate) fn list_ids(&self) -> Vec<TaskId> {
        let mut ids: Vec<_> = self
            .tasks
            .keys()
            .chain(self.archived.keys())
            .copied()
            .collect();
        ids.sort_unstable_by_key(|id| id.1);
        ids
    }

    pub(crate) fn archived_id(&self, key: &TaskKey) -> Option<TaskId> {
        self.keys
            .get(key)
            .copied()
            .filter(|id| self.archived.contains_key(id))
    }

    pub(crate) fn index_completed(
        &mut self,
        id: TaskId,
        key: TaskKey,
        row: crate::storage::Archived,
    ) -> Result<(), Error> {
        if self.keys.insert(key, id).is_some() || self.archived.insert(id, row).is_some() {
            return Err(Error::InvalidStore);
        }
        Ok(())
    }

    pub(crate) fn activate(&mut self, recovered: RecoveredTask) -> Result<(), Error> {
        let s = &recovered.state;
        if self.archived_id(&s.key) != Some(s.id) {
            return Err(Error::InvalidStore);
        }
        self.archived.remove(&s.id);
        self.keys.remove(&s.key);
        self.restore(recovered)
    }

    pub(crate) fn needs_prepare(&self, id: TaskId) -> bool {
        self.tasks.get(&id).is_some_and(|t| t.needs_prepare)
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
            completed_at_ms: p.completed_at_ms,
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
        p.completed_at_ms = s.completed_at_ms;
        if recovered.blocked.is_none()
            && s.completed
            && Some(t.durable.bytes) == t.selected_size()
            && !s.purging
        {
            p.completed_size = t.selected_size();
        }
        Ok(())
    }

    pub(crate) fn check_unit_range(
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
}
