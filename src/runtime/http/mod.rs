//! 只管理 HTTP 来源、任务优先级、传输轮次及重试时钟。每个任务自行调度 Range。
mod retry;
use super::{Binding, HttpState, HttpTask, Source};
use crate::{
    Direction, Download, EngineHandle, Error, Protocol, TaskId, bandwidth::Flow, http::HttpError,
    network::NetworkError,
};
use std::{
    cmp::Reverse,
    collections::{HashMap, HashSet},
};
use tokio::{
    sync::watch,
    task::JoinSet,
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

pub(super) struct Scheduler {
    h: EngineHandle,
    client: crate::http::Client,
    policy: super::RetryPolicy,
    max_jobs: usize,
    wake: Option<Instant>,
    runs: watch::Receiver<()>,
    availability: watch::Receiver<()>,
    jobs: HashMap<TaskId, Entry>,
    active: JoinSet<(TaskId, u8, Result<(), HttpError>)>,
    // 关闭时只取消网络等待，让已启动的写盘和断点提交自然完成。
    stop_http: tokio_util::sync::CancellationToken,
}

impl Scheduler {
    pub(super) fn new(
        h: EngineHandle,
        client: crate::http::Client,
        policy: super::RetryPolicy,
        max_jobs: usize,
    ) -> Self {
        Self {
            runs: h.network().changes(),
            availability: h.bandwidth().availability(),
            h,
            client,
            policy,
            max_jobs,
            wake: None,
            jobs: HashMap::new(),
            active: JoinSet::new(),
            stop_http: Default::default(),
        }
    }

    pub(super) fn state(&self, id: TaskId, download: Download) -> HttpState {
        if download == Download::Completed {
            return HttpState::Completed;
        }
        self.jobs
            .get(&id)
            .map_or(HttpState::AwaitingSource, |job| *job.status.borrow())
    }

    pub(super) async fn changed(&mut self) -> Result<(), Error> {
        tokio::select! {
            r=self.runs.changed()=>r.map_err(|_| Error::Closed)?,
            r=self.availability.changed()=>r.map_err(|_| Error::Closed)?,
            Some(result)=self.active.join_next(), if !self.active.is_empty()=>{
                let (id,spent,result)=result.map_err(|_|Error::Closed)?;
                self.finish(id,spent,result);
            }
            _=async { if let Some(at)=self.wake {sleep_until(at).await} }, if self.wake.is_some()=>{}
        }
        Ok(())
    }

    pub(super) async fn shutdown(mut self) {
        self.stop_http.cancel();
        while self.active.join_next().await.is_some() {}
        for (_, job) in self.jobs {
            job.publish(HttpState::Closed);
        }
    }

    pub(super) async fn bind(
        &mut self,
        binding: Binding,
        source: Source,
    ) -> Result<HttpTask, HttpError> {
        let client = &self.client;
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

    pub(super) async fn retry(&mut self, id: TaskId) -> Result<HttpTask, HttpError> {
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

    fn finish(&mut self, id: TaskId, spent: u8, result: Result<(), HttpError>) {
        // 删除与完成通知可能先于驱动退出。旧任务号绝不会应用到重新添加的任务。
        let Some(job) = self.jobs.get_mut(&id) else {
            return;
        };
        job.retries = spent;
        match result {
            Ok(()) => {
                job.publish(HttpState::Completed);
                self.jobs.remove(&id);
            }
            Err(error) => {
                let state = self.policy.after(error, &mut job.retries, Instant::now());
                if let HttpState::Waiting { until, reason } = state {
                    job.wait = Some((until, reason));
                }
                job.publish(state);
            }
        }
    }

    fn launch(&mut self, id: TaskId, slot: crate::network::DownloadSlot) {
        let job = &self.jobs[&id];
        let Some(deadline) = Instant::now().checked_add(self.policy.attempt_timeout) else {
            job.publish(HttpState::Failed(Error::InvalidInput.into()));
            return;
        };
        let (url, disk) = (job.source.url.clone(), job.source.disk);
        let h = self.h.for_task(id);
        let client = self.client.clone();
        job.publish(HttpState::Running);
        let stop = self.stop_http.clone();
        let round = crate::http::Attempt::new(deadline, Some(self.policy), job.retries);
        self.active.spawn(async move {
            let epoch = h.network().epoch();
            // 撤销只打断收包，让分片断点收尾后再交还任务名额。
            let cancel = async {
                tokio::select! { _=slot.revoked()=>{}, _=stop.cancelled()=>{} }
            };
            let attempt = client.run_until(&h, id, &url, disk, &round, cancel).await;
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
            (id, round.spent(), result)
        });
    }

    pub(super) async fn schedule(&mut self) -> Result<(), Error> {
        self.wake = None;
        self.availability.borrow_and_update();
        if self.jobs.is_empty() {
            return Ok(());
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
            self.max_jobs.min(session.slots.downloads)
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
        self.wake = next;
        Ok(())
    }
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
