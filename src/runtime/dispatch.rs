//! 单个事件循环持有来源和重试时钟。驱动各自运行，等待控制回执时仍能释放传输许可。
use super::{
    Binding, BtState, BtTask, Config, DriverState, Ed2kState, Ed2kTask, HttpState, HttpTask,
    Request, Source, TaskStatus,
};
use crate::{
    Direction, Download, EngineHandle, Error, Protocol, TaskId, bandwidth::Flow, http::HttpError,
    network::NetworkError,
};
use std::{
    cmp::Reverse,
    collections::{HashMap, HashSet},
};
use tokio::{
    sync::{mpsc, watch},
    task::{JoinHandle, JoinSet},
    time::{Instant, sleep_until},
};

struct Entry {
    id: TaskId,
    source: Source,
    events: crate::task::TaskEvents,
    status: watch::Sender<HttpState>,
    retries: u8,
    wait: Option<(Instant, HttpError)>,
    frozen: Option<Instant>,
}

impl Entry {
    fn new(id: TaskId, source: Source, events: crate::task::TaskEvents) -> Self {
        Self {
            id,
            source,
            events,
            status: watch::channel(HttpState::Queued).0,
            retries: 0,
            wait: None,
            frozen: None,
        }
    }

    fn observer(&self, id: TaskId) -> HttpTask {
        HttpTask {
            id,
            state: self.status.subscribe(),
        }
    }

    fn publish(&self, state: HttpState) {
        if self.status.send_if_modified(|old| {
            let changed = *old != state;
            *old = state;
            changed
        }) {
            use crate::diagnostics::http;
            match state {
                HttpState::Waiting { until, reason } => {
                    let ms = until.saturating_duration_since(Instant::now()).as_millis();
                    if let HttpError::RetryAfter { status, delay } = reason {
                        http(
                            self.id,
                            "http_retry",
                            true,
                            format_args!(
                                "retries={} retry_ms={ms} status={status} server_ms={}",
                                self.retries,
                                delay.as_millis()
                            ),
                        );
                    } else if matches!(
                        reason,
                        HttpError::Network(NetworkError::RetryAt(_) | NetworkError::Capacity)
                            | HttpError::Kernel(Error::Busy | Error::Blocked | Error::Draining)
                            | HttpError::Io(std::io::ErrorKind::WouldBlock)
                    ) {
                        http(self.id, "http_wait", false, format_args!("retry_ms={ms}"));
                    } else {
                        http(
                            self.id,
                            "http_retry",
                            true,
                            format_args!(
                                "retries={} retry_ms={ms} reason={reason:?}",
                                self.retries
                            ),
                        );
                    }
                }
                HttpState::Failed(HttpError::RetryAfter { status, delay }) => http(
                    self.id,
                    "task_failed",
                    true,
                    format_args!(
                        "retries={} status={status} server_ms={}",
                        self.retries,
                        delay.as_millis()
                    ),
                ),
                HttpState::Failed(reason) => http(
                    self.id,
                    "task_failed",
                    true,
                    format_args!("retries={} reason={reason:?}", self.retries),
                ),
                _ => http(
                    self.id,
                    "state",
                    false,
                    format_args!("state={state:?} retries={}", self.retries),
                ),
            }
            self.events.publish();
        }
    }

    fn ready(&mut self, gate: Option<HttpState>, now: Instant, next: &mut Option<Instant>) -> bool {
        if matches!(
            *self.status.borrow(),
            HttpState::Running | HttpState::Failed(_)
        ) {
            return false;
        }
        if let Some(gate) = gate {
            if self.wait.is_some() {
                self.frozen.get_or_insert(now);
            }
            self.publish(gate);
            return false;
        }
        if let Some((mut until, reason)) = self.wait {
            if let Some(start) = self.frozen.take() {
                let Some(resumed) = now.checked_add(until.saturating_duration_since(start)) else {
                    self.publish(HttpState::Failed(reason));
                    return false;
                };
                until = resumed;
                self.wait = Some((until, reason));
            }
            if until > now {
                *next = Some(next.map_or(until, |at| at.min(until)));
                self.publish(HttpState::Waiting { until, reason });
                return false;
            }
            self.wait = None;
        }
        true
    }
}

struct Dispatcher {
    bt: super::bittorrent::Registry,
    ed2k: super::edonkey::Registry,
    h: EngineHandle,
    config: Config,
    jobs: HashMap<TaskId, Entry>,
    active: JoinSet<(TaskId, Result<(), HttpError>)>,
    // 关闭时只取消网络等待，让已启动的写盘和断点提交自然完成。
    stop_http: tokio_util::sync::CancellationToken,
}

impl Dispatcher {
    // 每一项只读内存中的登记表和 watch，不对控制器发起额外的逐任务请求。
    fn status(&self, id: TaskId, mut view: crate::controller::TaskView) -> TaskStatus {
        let driver = match view.task.protocol {
            Protocol::Http if view.task.download == Download::Completed => {
                DriverState::Http(HttpState::Completed)
            }
            Protocol::Http => DriverState::Http(
                self.jobs
                    .get(&id)
                    .map_or(HttpState::AwaitingSource, |job| *job.status.borrow()),
            ),
            Protocol::Bt => {
                DriverState::Bt(self.bt.state(id, BtState::AwaitingSource, BtTask::state))
            }
            Protocol::Ed2k => DriverState::Ed2k(self.ed2k.jobs.state(
                id,
                Ed2kState::AwaitingSource,
                Ed2kTask::state,
            )),
        };
        // 驱动进入等待或失败时立即停止展示速率，控制器仍会结算最后一段正文。
        if !matches!(
            driver,
            DriverState::Http(HttpState::Running)
                | DriverState::Bt(BtState::Downloading)
                | DriverState::Ed2k(Ed2kState::Downloading)
        ) {
            view.rates.download_rate = 0;
        }
        if !matches!(
            driver,
            DriverState::Bt(BtState::Downloading | BtState::Seeding)
                | DriverState::Ed2k(Ed2kState::Downloading | Ed2kState::Sharing)
        ) {
            view.rates.upload_rate = 0;
        }
        TaskStatus { id, view, driver }
    }

    async fn bind(&mut self, binding: Binding, source: Source) -> Result<HttpTask, HttpError> {
        let client = &self.config.http;
        let id = match binding {
            Binding::Add {
                output,
                paused,
                input,
            } => {
                let output = crate::storage::canonical_output(output).await?;
                client
                    .add_with_input(&self.h, &source.url, output, paused, input)
                    .await?
            }
            Binding::Restore(id) => {
                client.check_source(&self.h, id, &source.url).await?;
                id
            }
        };
        let disk = source.disk;
        let job = self.jobs.entry(id).or_insert_with(|| {
            self.h.events.publish();
            Entry::new(id, source, self.h.events.clone())
        });
        if job.source.disk != disk {
            return Err(Error::Conflict.into());
        }
        Ok(job.observer(id))
    }

    async fn retry(&mut self, id: TaskId) -> Result<HttpTask, HttpError> {
        if self.h.snapshot(id).await?.task.deleting {
            return Err(Error::Deleting.into());
        }
        let job = self.jobs.get_mut(&id).ok_or(Error::Missing)?;
        if !matches!(*job.status.borrow(), HttpState::Failed(_)) {
            return Err(Error::Conflict.into());
        }
        crate::diagnostics::http(
            id,
            "manual_retry",
            false,
            format_args!("retries={}", job.retries),
        );
        job.retries = 0;
        job.wait = None;
        job.frozen = None;
        job.publish(HttpState::Queued);
        Ok(job.observer(id))
    }

    fn finish(&mut self, id: TaskId, result: Result<(), HttpError>) {
        // 删除与完成通知可能先于驱动退出。旧任务号绝不会应用到重新添加的任务。
        let Some(job) = self.jobs.get_mut(&id) else {
            return;
        };
        match result {
            Ok(()) => {
                job.publish(HttpState::Completed);
                self.jobs.remove(&id);
            }
            Err(error) => {
                let state = self
                    .config
                    .retry
                    .after(error, &mut job.retries, Instant::now());
                if let HttpState::Waiting { until, reason } = state {
                    job.wait = Some((until, reason));
                }
                job.publish(state);
            }
        }
    }

    fn launch(&mut self, id: TaskId, slot: crate::network::DownloadSlot) {
        let job = &self.jobs[&id];
        let Some(deadline) = Instant::now().checked_add(self.config.retry.attempt_timeout) else {
            job.publish(HttpState::Failed(Error::InvalidInput.into()));
            return;
        };
        let (url, disk) = (job.source.url.clone(), job.source.disk);
        let h = self.h.for_task(id);
        let client = self.config.http.clone();
        job.publish(HttpState::Running);
        let stop = self.stop_http.clone();
        self.active.spawn(async move {
            let epoch = h.network().epoch();
            let attempt = tokio::select! {
                biased;
                _ = slot.revoked() => Err(HttpError::Cancelled),
                result = client.run_until(&h, id, &url, disk, deadline, &stop) => result,
            };
            let result = match attempt {
                // 解析和登记之间换网，旧地址没有拨号权。按撤销重新调度，在新网络重做解析与授权。
                // 同代连接失效仍消耗原重试预算，应用的地址拒绝也不能通过换网绕过。
                Err(HttpError::Network(NetworkError::Stale | NetworkError::Policy))
                    if h.network().epoch() != epoch =>
                {
                    Err(HttpError::Cancelled)
                }
                other => other,
            };
            (id, result)
        });
    }

    async fn schedule(&mut self) -> Result<Option<Instant>, Error> {
        self.bt.prune(&self.h).await?;
        self.ed2k.jobs.prune(&self.h).await?;
        if self.jobs.is_empty() {
            return Ok(None);
        }
        let manager = self.h.management();
        let session = manager.session().await?;
        let tasks = manager.list().await?;
        let now = Instant::now();
        let mut seen = HashSet::with_capacity(self.jobs.len());
        let mut ready = Vec::new();
        let mut next = None;
        let bandwidth = self.h.bandwidth();
        for (id, view) in tasks {
            let Some(job) = self.jobs.get_mut(&id) else {
                continue;
            };
            seen.insert(id);
            if view.task.download == Download::Completed {
                job.publish(HttpState::Completed);
                self.jobs.remove(&id);
                continue;
            }
            let gate = if view.paused_or_deleting() {
                Some(HttpState::Paused)
            } else if !session.online {
                Some(HttpState::Offline)
            } else if session.slots.downloads == 0
                || bandwidth.blocked(Flow(id, Protocol::Http, Direction::Download), None)
            {
                Some(HttpState::Blocked)
            } else {
                None
            };
            if job.ready(gate, now, &mut next) {
                ready.push((Reverse(view.priority), id));
            }
        }
        self.jobs.retain(|id, job| {
            if seen.contains(id) {
                return true;
            }
            job.publish(HttpState::Removed);
            false
        });
        // 同优先级沿用创建顺序。后台等待不占探测、连接或下载许可。
        ready.sort_by_key(|(priority, _)| *priority);
        let max = if self.h.network().task_scoped() {
            session.slots.downloads
        } else {
            self.config.http_jobs.get().min(session.slots.downloads)
        };
        for (_, id) in ready {
            if self.active.len() < max
                && let Some(slot) = self.h.network().start_download(id, crate::Protocol::Http)
            {
                self.launch(id, slot);
            } else {
                self.jobs[&id].publish(HttpState::Queued);
            }
        }
        Ok(next)
    }

    async fn drive(&mut self, mut incoming: mpsc::Receiver<Request>) -> Result<(), Error> {
        let mut runs = self.h.network().changes();
        let mut updates = self.h.updates.clone();
        let mut availability = self.h.bandwidth().availability();
        let mut wake = None;
        loop {
            tokio::select! {
                request = incoming.recv() => match request {
                    None => return Ok(()),
                    Some(Request::BtInbound(config,reply)) => {
                        let _=reply.send(self.bt.matching(&config)
                            .filter(|t| matches!(t.state(),super::BtState::Downloading|super::BtState::Seeding))
                            .map(super::BtTask::id).collect());
                        continue;
                    }
                    Some(Request::EdInbound(config,reply)) => {
                        let _=reply.send(self.ed2k.jobs.matching(&config)
                            .filter(|t| matches!(t.state(),super::Ed2kState::Downloading|super::Ed2kState::Sharing))
                            .map(super::Ed2kTask::weak).collect());
                        continue;
                    }
                    Some(Request::Ed2k(request)) => {
                        self.ed2k.request(request, &self.h, self.config.network).await;
                        continue;
                    }
                    Some(Request::Bt(request)) => {
                        self.bt.request(request, &self.h, self.config.network).await;
                        continue;
                    }
                    Some(Request::State(id,reply)) => {
                        let _ = reply.send(self.h.snapshot(id).await.map(|view| self.status(id, view)));
                        continue;
                    }
                    Some(Request::List(rows, reply)) => {
                        if !reply.is_closed() {
                            let _ = reply.send(rows.into_iter().map(|(id, view)| self.status(id, view)).collect());
                        }
                        continue;
                    }
                    Some(Request::Bind(target,source,reply)) => {
                        let _ = reply.send(self.bind(target,source).await);
                    }
                    Some(Request::Retry(id,reply)) => {
                        let _ = reply.send(self.retry(id).await);
                    }
                },
                changed = runs.changed() => changed.map_err(|_| Error::Closed)?,
                changed = updates.changed() => changed.map_err(|_| Error::Closed)?,
                result = self.bt.reap() => { result?; self.h.events.publish(); continue; }
                result = self.ed2k.jobs.reap() => { result?; self.h.events.publish(); continue; }
                changed = availability.changed() => changed.map_err(|_| Error::Closed)?,
                Some(result) = self.active.join_next(), if !self.active.is_empty() => {
                    let (id,result) = result.map_err(|_|Error::Closed)?;
                    self.finish(id,result);
                }
                _ = async { if let Some(at) = wake {sleep_until(at).await} }, if wake.is_some() => {}
            }
            // 合并本轮通知。重读开始后到达的变更仍会触发下一轮。
            updates.borrow_and_update();
            availability.borrow_and_update();
            wake = if incoming.is_closed() {
                None
            } else {
                self.schedule().await?
            };
        }
    }
}

pub(super) async fn run(
    h: EngineHandle,
    config: Config,
    incoming: mpsc::Receiver<Request>,
    worker: JoinHandle<()>,
) -> Result<(), Error> {
    let mut dispatcher = Dispatcher {
        bt: Default::default(),
        ed2k: Default::default(),
        h,
        config,
        jobs: HashMap::new(),
        active: JoinSet::new(),
        stop_http: Default::default(),
    };
    let result = dispatcher.drive(incoming).await;
    // Tracker 停止通告有独立的等待上限。立即撤销其它驱动，让它们先归还连接和正文许可。
    // 控制器最后关闭，仍会等待持有作业句柄的磁盘操作并提交可靠状态。
    let http = async {
        dispatcher.stop_http.cancel();
        while dispatcher.active.join_next().await.is_some() {}
        for (_, job) in dispatcher.jobs {
            job.publish(HttpState::Closed);
        }
    };
    let (bt_stopped, ed2k_stopped, ()) = tokio::join!(
        dispatcher.bt.shutdown(),
        dispatcher.ed2k.jobs.shutdown(),
        http,
    );
    let stopped = dispatcher.h.shutdown().await;
    worker.await.map_err(|_| Error::Closed)?;
    dispatcher.h.network().drain_services().await;
    result.and(bt_stopped).and(ed2k_stopped).and(stopped)
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::transfer::DiskId;
    use std::time::Duration;

    #[test]
    fn offline_and_pause_freeze_one_pending_timer_and_never_wake_early() {
        let mut entry = Entry::new(
            crate::TaskId(1, 1),
            Source {
                url: "https://example.invalid/".into(),
                disk: DiskId(1),
            },
            Default::default(),
        );
        let now = Instant::now();
        let at = |secs| now + Duration::from_secs(secs);
        entry.wait = Some((at(12), HttpError::Status(503)));
        let mut wake = None;
        assert!(!entry.ready(Some(HttpState::Offline), at(2), &mut wake));
        assert!(!entry.ready(Some(HttpState::Paused), at(15), &mut wake));
        assert_eq!(wake, None);
        assert!(!entry.ready(None, at(20), &mut wake));
        assert_eq!(wake, Some(at(30)));
        assert!(!entry.ready(None, at(29), &mut wake));
        assert!(entry.ready(None, at(30), &mut wake));
        assert!(entry.wait.is_none());
    }
}
