//! HTTP 与 BT 共用下载名额。调度器合并进度、保存状态并通知列表刷新。
use super::{Manager, Protocol, Status, Task, TaskKey, TaskResult, failed, task_key};
use std::time::Duration;
use tokio::runtime::Handle;

/// 调度器可被操作提前唤醒，HTTP 进度仍按此最小间隔采集。
pub(crate) const SCHEDULE_INTERVAL: Duration = Duration::from_millis(500);

impl Manager {
    /// 收尾后再分配名额，HTTP 与 BT 共用同一个并发上限。
    pub(crate) fn schedule(&mut self, runtime: &Handle) {
        self.finish_http_runs(runtime);
        // 受限时只收尾已取消的 HTTP 作业，不再采样、上报进度或启动新任务。
        if !self.config.network_allowed() {
            return;
        }
        self.flush_http_checkpoints();
        self.confirm_http_paths();
        self.advance_active_torrents();
        self.flush_bt_changes();
        self.sample_running();

        // 正在探测、传输或等待写盘退出的任务都占用名额。配置为 0 时不限制任务数。
        let limit = self.config.max_concurrent_downloads;
        let mut available = if limit == 0 {
            usize::MAX
        } else {
            let bt = self
                .tasks
                .values()
                .filter(|task| {
                    task.client_id == self.config.client_id
                        && task.protocol == Protocol::Torrent
                        && matches!(task.status, Status::Resolving | Status::Downloading)
                })
                .count();
            limit.saturating_sub(self.running.len() + self.stopping.len() + bt)
        };
        if available == 0 {
            return;
        }
        // 按创建时间分配名额，时间相同再按任务键排序，避免哈希表遍历顺序影响队列。
        let mut queued: Vec<_> = self
            .tasks
            .iter()
            // 本机 HTTP 和 BT 引擎共享名额，远程任务不参与调度。
            .filter(|(_, task)| {
                task.client_id == self.config.client_id && task.status == Status::Queued
            })
            .map(|(key, task)| (task.created_at, key.clone()))
            .collect();
        queued.sort_unstable_by(|(a, left), (b, right)| {
            (a, &left.task_id, &left.client_id, left.protocol as u8).cmp(&(
                b,
                &right.task_id,
                &right.client_id,
                right.protocol as u8,
            ))
        });
        for (_, key) in queued {
            let task = self.tasks[&key].clone();
            tracing::info!(
                operation = "schedule_start", task = %crate::logging::task_tag(&task.task_id),
                protocol = ?task.protocol, http_running = self.running.len(),
                stopping = self.stopping.len(), limit, downloaded = task.total_done, "开始调度任务"
            );
            let result = match task.protocol {
                Protocol::Http => self.start_http(runtime, task),
                Protocol::Torrent => self.start_torrent(&key, task),
            };
            match result {
                Ok(()) => {
                    available -= 1;
                    if available == 0 {
                        break;
                    }
                }
                Err(error) => self.fail_run(&key, error),
            }
        }
    }

    /// 仅在网络由放行变为禁止时执行一次。用户暂停的任务不重新入队。
    pub(super) fn suspend_transfers(&mut self) -> TaskResult<()> {
        self.torrent.pause_all()?;
        for run in self.running.values_mut() {
            run.requeue();
        }
        let active: Vec<_> = self
            .tasks
            .values()
            .filter(|task| {
                task.client_id == self.config.client_id
                    && task.protocol == Protocol::Torrent
                    && matches!(task.status, Status::Resolving | Status::Downloading)
            })
            .map(task_key)
            .collect();
        tracing::info!(
            http = self.running.len(),
            bt = active.len(),
            "当前为移动网络且禁止使用流量，停止传输和进度上报，活动任务重新排队"
        );
        for key in active {
            if let Err(reason) =
                self.finish_transfer(self.tasks[&key].clone(), Some(Status::Queued))
            {
                self.fail_run(&key, reason);
            }
        }
        Ok(())
    }

    /// 正文已写完时优先保留完成状态，避免同时收到暂停而丢失结果。
    pub(super) fn finish_transfer(
        &mut self,
        mut task: Task,
        stop: Option<Status>,
    ) -> TaskResult<()> {
        if task.status != Status::Completed
            && let Some(status) = stop
        {
            task.transition(status);
        }
        self.commit_run(task)
    }

    /// 先持久化再发布，完成的任务从调度内存中移除。
    pub(super) fn commit_run(&mut self, mut task: Task) -> TaskResult<()> {
        task.touch();
        self.store
            .save(&task)
            .inspect_err(|error| {
                let _span = tracing::error_span!(
                    "save_task", task = %crate::logging::task_tag(&task.task_id), status = ?task.status
                )
                .entered();
                crate::logging::db_error("save_task", error.as_ref());
            })
            .map_err(failed)?;
        let key = task_key(&task);
        if self
            .tasks
            .get(&key)
            .is_none_or(|old| old.status != task.status)
        {
            tracing::info!(
                operation = "schedule_state", task = %crate::logging::task_tag(&task.task_id),
                previous = ?self.tasks.get(&key).map(|t| t.status), status = ?task.status,
                total_done = task.total_done, total_size = task.total_size, "任务状态已保存"
            );
        }
        // 列表拿到键后再查摘要。已完成任务可直接从数据库读取，无需常驻内存。
        self.bt_changes.remove(&key);
        self.emit_task_change(&key);
        if task.status == Status::Completed {
            self.tasks.remove(&key);
        } else {
            self.tasks.insert(key, task);
        }
        Ok(())
    }

    /// 记录失败并保存错误状态。保存失败时仍更新内存，避免任务一直显示运行中。
    pub(crate) fn fail_run(&mut self, key: &TaskKey, error: impl std::fmt::Display) {
        let error = error.to_string();
        let Some(mut task) = self.tasks.get(key).cloned() else {
            return;
        };
        // 丢弃异常句柄，用户主动重试时重新加载，避免重复返回相同的原生错误。
        if task.protocol == Protocol::Torrent && self.torrent.pause(&task).is_err() {
            tracing::error!(
                operation = "bt_cleanup", task = %crate::logging::task_tag(&task.task_id),
                "BT 任务失败后未能移除句柄"
            );
        }
        tracing::warn!(
            operation = "fail_run", task = %crate::logging::task_tag(&key.task_id),
            protocol = ?task.protocol, previous = ?task.status, downloaded = task.total_done,
            "任务执行失败，等待手动重试"
        );
        task.mark_failed(error);
        if self.commit_run(task.clone()).is_err() {
            tracing::error!(
                operation = "save_download_error", task = %crate::logging::task_tag(&key.task_id),
                "错误状态未写入数据库，本次仅更新内存"
            );
            self.emit_task_change(key);
            self.tasks.insert(key.clone(), task);
        }
    }
}
