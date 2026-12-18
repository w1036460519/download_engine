//! HTTP 作业生命周期、路径交接、断点与进度采样。

use std::{
    fs,
    path::{Path, PathBuf},
    sync::{
        Arc,
        atomic::{AtomicU64, Ordering},
    },
    time::{Duration, Instant},
};

use tokio::{runtime::Handle, sync::oneshot, task::JoinHandle};
use tracing::instrument::WithSubscriber;

use super::{
    Manager, Task, TaskKey, TaskResult, failed, paths::reserve_file, scheduler::SCHEDULE_INTERVAL,
    task_key, valid_relative,
};
use crate::{
    http::{CancellationToken, Download, DownloadError, Metadata, Outcome},
    task::{Status, StopAction, TaskFile, TaskParams, cover},
};

/// 占用一个并发名额的一次运行，从探测或下载开始。
pub(crate) struct Run {
    /// 通知引擎停止，等待后台作业结束后再处理文件。
    cancel: CancellationToken,
    /// 网络策略要求停止时置为真，作业退出后自动排队。用户暂停则保持暂停。
    requeue: bool,
    /// 取消只发出停止信号。等作业退出后才能删除文件或启动下一轮。
    job: JoinHandle<FinishedRun>,
    /// 首次 HTTP 下载只交接元数据和路径，响应流始终由同一作业持有。
    http_path: Option<oneshot::Receiver<HttpPathRequest>>,

    /// 同一作业只有一个待提交快照，避免慢盘下积压。
    checkpoints: tokio::sync::mpsc::Receiver<crate::http::CheckpointUpdate>,
    /// 包含续传前已完成的字节。用于界面进度，可能领先最近一次已同步的断点。
    written: Arc<AtomicU64>,
    /// 上次刷新进度的时间，限制频繁唤醒调度器时的采样次数。
    progress_at: Instant,
    /// 上一次测速的时间与累计写入量，独立于进度刷新。
    rate_at: Instant,
    rate_bytes: u64,
}

/// 对齐 libtorrent stat_channel::second_tick，按实际间隔换算 B/s，分别取整。
fn http_rate(previous: f64, bytes: u64, elapsed: Duration) -> f64 {
    let sample = u128::from(bytes) * 1000 / elapsed.as_millis().max(1);
    (previous.max(0.0) * 4.0 / 5.0).floor() + (sample / 5) as f64
}

/// 探测拿到文件名后，管理器先解决重名并保存任务，再把实际路径交还下载作业。
struct HttpPathRequest {
    metadata: Metadata,
    reply: oneshot::Sender<Result<PathBuf, DownloadError>>,
}

/// 一次后台作业的结果，交给管理器统一落库。
pub(crate) enum FinishedRun {
    Http(Result<Outcome, DownloadError>),
    Failed(String),
}

impl Run {
    pub(super) fn requeue(&mut self) {
        self.requeue = true;
        self.cancel();
    }

    fn cancel(&self) {
        self.cancel.cancel();
    }

    pub(crate) async fn finish(self) -> FinishedRun {
        self.job
            .await
            .unwrap_or_else(|error| FinishedRun::Failed(error.to_string()))
    }
}

/// 探测期间持有请求名额，等待路径时允许暂停、删除或关闭服务。
async fn first_download(
    engine: crate::http::HttpEngine,
    url: reqwest::Url,
    token: CancellationToken,
    send: oneshot::Sender<HttpPathRequest>,
) -> FinishedRun {
    let prepared = match engine.prepare(url.clone(), &token).await {
        Ok(prepared) => prepared,
        Err(error) => return FinishedRun::Http(Err(error)),
    };
    let (reply, path) = oneshot::channel();
    let request = HttpPathRequest {
        metadata: prepared.metadata.clone(),
        reply,
    };
    if send.send(request).is_err() {
        return FinishedRun::Failed("HTTP 路径请求已关闭".into());
    }
    let result = tokio::select! {
        biased;
        _ = token.cancelled() => return FinishedRun::Http(Ok(Outcome::Paused {checkpoint: None})),
        result = path => result,
    };
    let path = match result {
        Ok(Ok(path)) => path,
        Ok(Err(error)) => return FinishedRun::Http(Err(error)),
        Err(_) => return FinishedRun::Failed("HTTP 路径确认已关闭".into()),
    };
    let request = Download {
        url,
        path,
        checkpoint: None,
    };
    FinishedRun::Http(engine.transfer(request, token, prepared).await)
}

impl Manager {
    /// 先处理已退出的作业，再分配空出的名额，避免同一任务重复启动。
    pub(super) fn finish_http_runs(&mut self, runtime: &Handle) {
        // 先收集已经结束的任务键，再移出运行记录并处理结果。
        let finished: Vec<_> = self
            .running
            .iter()
            .filter(|(_, run)| run.job.is_finished())
            .map(|(key, _)| key.clone())
            .collect();
        for key in finished {
            let run = self.running.remove(&key).expect("运行记录存在");
            // 小文件可能在首次定时采样前写完，使用本次实际新增字节和运行时长。
            if !run.requeue
                && let Some(task) = self.tasks.get_mut(&key)
                && task.status == Status::Downloading
                && task.download_rate_history.is_empty()
            {
                let bytes = run.written.load(Ordering::Relaxed);
                if bytes > run.rate_bytes {
                    task.rate = http_rate(task.rate, bytes - run.rate_bytes, run.rate_at.elapsed());
                    task.max_rate = task.max_rate.max(task.rate);
                    task.total_done = bytes;
                    task.sample_history(true);
                }
            }
            let requeue = run.requeue;
            let finished = runtime.block_on(run.finish());
            if let Err(error) = self.apply_run(&key, finished, requeue.then_some(Status::Queued)) {
                self.fail_run(&key, error);
            }
        }
    }

    /// 已有路径的任务重新校验资源，首次下载等管理器确认保存位置。
    pub(super) fn start_http(&mut self, runtime: &Handle, task: Task) -> TaskResult<()> {
        let key = task_key(&task);
        let url = reqwest::Url::parse(&task.task_id).map_err(failed)?;
        let previous = task.total_done;
        let written = Arc::new(AtomicU64::new(previous));
        let (sender, checkpoints) = tokio::sync::mpsc::channel(1);
        let engine = self.engine.tracking(
            written.clone(),
            task.http_parts.clone(),
            self.config.max_retries,
            sender,
        );
        let cancel = CancellationToken::new();
        let token = cancel.clone();
        let (job, http_path) = if let Some(file) = task.files.first() {
            let path = task
                .file_path(file)
                .ok_or_else(|| failed("HTTP 任务路径无效"))?;
            let request = Download {
                url,
                path,
                checkpoint: task.http_checkpoint(),
            };
            self.set_status(task, Status::Downloading)?;
            let job = runtime.spawn(
                async move {
                    // 探测失败时文件还未打开，不应丢弃之前同步过的断点。
                    match engine.prepare(request.url.clone(), &token).await {
                        Ok(prepared) => {
                            FinishedRun::Http(engine.transfer(request, token, prepared).await)
                        }
                        Err(DownloadError::Cancelled) => FinishedRun::Http(Ok(Outcome::Paused {
                            checkpoint: request.checkpoint,
                        })),
                        Err(error) => FinishedRun::Http(Err(error)),
                    }
                }
                .with_subscriber(crate::logging::dispatch()),
            );
            (job, None)
        } else {
            self.set_status(task, Status::Resolving)?;
            let (send, receive) = oneshot::channel();
            let job = runtime.spawn(
                first_download(engine, url, token, send)
                    .with_subscriber(crate::logging::dispatch()),
            );
            (job, Some(receive))
        };
        let started = Instant::now();
        self.running.insert(
            key,
            Run {
                cancel,
                requeue: false,
                job,
                http_path,
                checkpoints,

                written,
                progress_at: started,
                rate_at: started,
                rate_bytes: previous,
            },
        );
        Ok(())
    }

    /// 周期断点按已同步的字节入库，内存进度仍使用实时采样。清除操作需要回执。
    pub(super) fn flush_http_checkpoints(&mut self) {
        use crate::http::CheckpointUpdate;
        for (key, run) in &mut self.running {
            let Ok(update) = run.checkpoints.try_recv() else {
                continue;
            };
            let Some(task) = self.tasks.get_mut(key) else {
                continue;
            };
            let (checkpoint, reply) = match update {
                CheckpointUpdate::Save(cp) => (Some(cp), None),
                CheckpointUpdate::Clear(reply) => (None, Some(reply)),
            };
            // 只有 HTTP 的单个文件及其恢复信息参与本次写入。提交失败保留上一版断点。
            let mut saved = task.clone();
            saved.update_http_segments(checkpoint.as_ref());
            saved.total_done = saved.http_total_done();
            let result = self.store.save(&saved);
            match &result {
                Ok(()) => {
                    // 同步期间下载仍会推进，不能用较早的 saved.total_done 覆盖实时进度。
                    task.extents = saved.extents;
                    task.files = saved.files;
                    task.total_size = saved.total_size;
                    task.supports_range = saved.supports_range;
                }
                Err(error) => {
                    let _span = tracing::error_span!(
                        "http_checkpoint", task = %crate::logging::task_tag(&key.task_id),
                        clearing = reply.is_some(), synced_bytes = saved.total_done
                    )
                    .entered();
                    crate::logging::db_error("http_checkpoint", error.as_ref());
                }
            }
            // 只有清除请求需要回执。回执失败时引擎不会截断旧文件。
            if let Some(reply) = reply {
                let _ = reply.send(result.map_err(|e| e.to_string()));
            }
        }
    }

    pub(super) fn confirm_http_paths(&mut self) {
        let requests: Vec<_> = self
            .running
            .iter_mut()
            .filter_map(|(key, run)| {
                if run.cancel.is_cancelled() {
                    return None;
                }
                let request = run.http_path.as_mut()?.try_recv().ok()?;
                run.http_path = None;
                // 首次下载从确认保存路径开始计时，排除元数据探测等待。
                run.rate_at = Instant::now();
                run.progress_at = run.rate_at;
                Some((key.clone(), request))
            })
            .collect();
        for (key, request) in requests {
            let task = self.tasks[&key].clone();
            let result = self.prepare_transfer(task, request.metadata);
            if result.is_err() {
                tracing::error!(
                    operation = "http_reserve", task = %crate::logging::task_tag(&key.task_id),
                    "未能确认下载路径，已阻止正文写入"
                );
            }
            if request.reply.send(result).is_err() {
                tracing::warn!(
                    operation = "http_reserve", task = %crate::logging::task_tag(&key.task_id),
                    "路径确认时下载作业已退出"
                );
            }
        }
    }

    /// 创建占位文件并持久化路径，成功后才允许写入正文。
    fn prepare_transfer(
        &mut self,
        mut task: Task,
        metadata: Metadata,
    ) -> Result<PathBuf, DownloadError> {
        let name = Path::new(&metadata.file_name);
        if task.directory.as_os_str().is_empty()
            || !valid_relative(name)
            || name.components().count() != 1
        {
            return Err(DownloadError::InvalidPath("下载目录或文件名称无效".into()));
        }
        self.check_download_root(&task.directory)
            .map_err(|e| DownloadError::InvalidPath(e.to_string()))?;
        let path = reserve_file(&task.directory, name, |path| {
            self.download_path_reserved(path)
        })
        .inspect_err(|error| crate::logging::io_error("http_create_placeholder", error))?;
        let relative_path = PathBuf::from(path.file_name().expect("已预留文件名"));
        task.name = relative_path.to_string_lossy().into_owned();
        let tag = crate::logging::task_tag(&task.task_id);
        tracing::debug!(
            operation = "http_reserve", task = %tag, renamed = task.name != metadata.file_name,
            "已为下载预留文件"
        );
        task.total_size = metadata.size;
        task.supports_range = metadata.supports_range;
        task.files = vec![TaskFile {
            index: 0,
            relative_path,
            size: metadata.size,
            selected: true,
            segments: metadata.size.map(|size| cover(size, Vec::new())),
        }];
        task.transition(Status::Downloading);
        if let Err(error) = self.commit_run(task) {
            // 下载作业尚未收到路径，当前占位文件没有正文，可以安全清理。
            if let Err(cleanup) = fs::remove_file(&path) {
                tracing::warn!(
                    operation = "http_cleanup_placeholder", task = %tag,
                    io_kind = ?cleanup.kind(), os_code = cleanup.raw_os_error(),
                    "任务保存失败后未能清理占位文件"
                );
            }
            return Err(DownloadError::Checkpoint(error.to_string()));
        }
        Ok(path)
    }

    /// 进度按调度间隔采样，速度按实际间隔计算。只有界面可见的数据变化才发事件。
    pub(super) fn sample_running(&mut self) {
        for (key, run) in &mut self.running {
            if run.requeue || run.http_path.is_some() {
                continue;
            }
            let at = Instant::now();
            if at.duration_since(run.progress_at) < SCHEDULE_INTERVAL {
                continue;
            }
            let Some(task) = self.tasks.get_mut(key) else {
                continue;
            };
            let bytes = run.written.load(Ordering::Relaxed);
            run.progress_at = at;
            let elapsed = at.duration_since(run.rate_at);
            let reset = bytes < task.total_done;
            let rate = if reset || elapsed >= Duration::from_secs(1) {
                let delta = bytes.saturating_sub(run.rate_bytes);
                run.rate_at = at;
                run.rate_bytes = bytes;
                if reset {
                    // 续传回退到从头下载时，清空旧速率。
                    0.0
                } else {
                    http_rate(task.rate, delta, elapsed)
                }
            } else {
                task.rate
            };
            if task.total_done == bytes && task.rate == rate {
                continue;
            }
            task.rate = rate;
            task.max_rate = task.max_rate.max(rate);
            task.total_done = bytes;
            task.touch();
            // 首个测速周期之前只更新进度，避免给短任务记录虚假的零速。
            if task.status == Status::Downloading
                && (rate > 0.0 || !task.download_rate_history.is_empty())
            {
                task.sample_history(true);
            }
            if let Some(sink) = &self.task_events {
                sink(key.clone());
            }
        }
    }

    /// 暂停或删除时取出运行记录并发出取消，由调用方在管理器锁外等待。
    pub(crate) fn take_run(
        &mut self,
        params: &TaskParams,
        action: StopAction,
    ) -> TaskResult<Option<(TaskKey, Run)>> {
        let key = self.operation_key(params)?;
        Ok(self.running.remove(&key).map(|run| {
            // 在发出取消前标记删除中，迟到的下载结果就不会把任务改成暂停或完成。
            if action == StopAction::Delete
                && let Some(task) = self.tasks.get_mut(&key)
            {
                task.transition(Status::Deleting);
            }
            run.cancel();
            self.stopping.insert(key.clone());
            (key, run)
        }))
    }

    /// 退出服务时取消所有作业，等待它们返回后再保存各自的断点。
    pub(crate) fn drain_runs(&mut self) -> Vec<(TaskKey, Run)> {
        self.running
            .drain()
            .inspect(|(_, run)| run.cancel())
            .collect()
    }

    /// 合并后台结果和管理器采样的历史数据，再提交最终状态。
    pub(crate) fn apply_run(
        &mut self,
        key: &TaskKey,
        finished: FinishedRun,
        stop: Option<Status>,
    ) -> TaskResult<()> {
        self.stopping.remove(key);
        // 删除只等待写盘退出，不能再发布暂停、完成或错误。
        let Some(current) = self
            .tasks
            .get(key)
            .filter(|task| task.status != Status::Deleting)
            .cloned()
        else {
            return Ok(());
        };
        match finished {
            FinishedRun::Http(result) => {
                let mut task = current;
                match result {
                    Ok(Outcome::Completed { bytes }) => {
                        task.total_done = bytes;
                        // 原先大小未知时，不根据最后一帧的速率反推全部历史。
                        task.transition(Status::Completed);
                        task.total_size = Some(bytes);
                        task.update_http_segments(None);
                    }
                    Ok(Outcome::Paused { checkpoint }) => {
                        task.transition(Status::Paused);
                        task.update_http_segments(checkpoint.as_ref());
                    }
                    Err(error) => {
                        task.mark_failed(error.diagnostic());
                        let cause = error.failure_kind();
                        task.failure_kind = Some(cause.into());
                        task.http_status = error.http_status();
                        // 新断点只包含已同步的区间。探测或写盘失败时保留上次已提交的进度。
                        // 版本不匹配或顺序覆盖前，必须先由 flush_http_checkpoints 确认清除旧区间。
                        if let Some(checkpoint) = error.checkpoint() {
                            task.update_http_segments(Some(checkpoint));
                        }
                        let checkpoint_bytes = task.http_total_done();
                        tracing::warn!(
                            operation = "http_finish", task = %crate::logging::task_tag(&key.task_id),
                            cause, status = task.http_status,
                            resumable = checkpoint_bytes > 0, checkpoint_bytes,
                            "HTTP 作业失败，将按最后确认的断点更新任务"
                        );
                    }
                }
                if task.total_size.is_some_and(crate::http::parts::multiple) {
                    task.supports_range = !task.http_parts.snapshot().is_empty();
                }
                task.total_done = task.http_total_done();
                task.restore_parts();
                self.finish_transfer(task, stop)
            }
            FinishedRun::Failed(message) => {
                if let Some(status) = stop {
                    tracing::warn!(
                        operation = "http_stop", task = %crate::logging::task_tag(&key.task_id),
                        ?status, "作业异常退出，保留停止请求指定的状态"
                    );
                    self.set_status(current, status)
                } else {
                    Err(failed(message))
                }
            }
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use std::{
        io::{Read, Write},
        net::TcpListener,
        time::Duration,
    };

    #[tokio::test]
    async fn cancel_while_waiting_for_http_path_releases_request() {
        let server = TcpListener::bind("127.0.0.1:0").unwrap();
        let url = format!("http://{}/fixture", server.local_addr().unwrap())
            .parse()
            .unwrap();
        let serving = std::thread::spawn(move || {
            let (mut socket, _) = server.accept().unwrap();
            let mut request = [0; 2048];
            assert!(socket.read(&mut request).unwrap() > 0);
            socket
                .write_all(b"HTTP/1.1 200 OK\r\nContent-Length: 3\r\n\r\nabc")
                .unwrap();
        });
        let engine = crate::http::HttpEngine::new(1).unwrap();
        let cancel = CancellationToken::new();
        let (send, receive) = oneshot::channel();
        let job = tokio::spawn(first_download(engine, url, cancel.clone(), send));
        let request = tokio::time::timeout(Duration::from_secs(3), receive)
            .await
            .unwrap()
            .unwrap();
        cancel.cancel();
        let result = tokio::time::timeout(Duration::from_secs(2), job)
            .await
            .unwrap()
            .unwrap();
        assert!(matches!(
            result,
            FinishedRun::Http(Ok(Outcome::Paused { checkpoint: None }))
        ));
        assert!(request.reply.is_closed());
        serving.join().unwrap();
    }

    #[test]
    fn http_rate_matches_libtorrent_ticks() {
        let second = Duration::from_secs(1);
        assert_eq!(http_rate(0.0, 1000, second), 200.0);
        assert_eq!(http_rate(1000.0, 0, second), 800.0);
        assert_eq!(http_rate(800.0, 2000, second), 1040.0);
        assert_eq!(http_rate(1000.0, 1500, Duration::from_millis(1500)), 1000.0);
        assert_eq!(http_rate(1.0, 4, second), 0.0);
        assert_eq!(http_rate(-1.0, 250, Duration::from_millis(500)), 100.0);
    }
}
