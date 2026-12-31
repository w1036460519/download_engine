//! 只在任务事件、来源变化和到期时重排。Kad 进行中的查源不会因另一条连接的进度而重启。
use super::{
    Ed2kConfig, Ed2kError, Ed2kState as State, Result, Status, Task,
    jobs::{Changes, peer_blocked},
    kad,
    peers::Peers,
    server,
    services::{Files, Services},
};
use crate::{
    Download, EngineHandle, Error,
    network::{Limits, NetworkError},
};
use futures_util::future::BoxFuture;
use std::{future::pending, sync::Arc, time::Duration};
use tokio::{
    sync::watch,
    time::{Instant, sleep_until},
};
use tokio_util::sync::CancellationToken;

pub(super) struct Driver {
    pub delivery: Option<super::peers::Delivery>,
    pub h: EngineHandle,
    pub task: Arc<Task>,
    pub config: Arc<Ed2kConfig>,
    pub limits: Limits,
    pub services: Services,
    pub status: watch::Sender<Status>,
    pub stop: CancellationToken,
}

type Lookup = BoxFuture<'static, Result<kad::SourceReport>>;
fn lookup(tracking: Arc<kad::Tracking>, retry: bool) -> Lookup {
    Box::pin(async move {
        if retry {
            tokio::time::sleep(Duration::from_secs(5)).await;
        }
        tracking
            .next(Instant::now() + Duration::from_secs(8 * 3600))
            .await
    })
}
async fn timer(at: Option<Instant>) {
    match at {
        Some(at) => sleep_until(at).await,
        None => pending().await,
    }
}
async fn server_change(files: &mut Files) {
    match &mut files.server {
        Some(s) => {
            let _ = s.changed.changed().await;
        }
        None => pending().await,
    }
}
async fn kad_result(next: &mut Option<Lookup>) -> Result<kad::SourceReport> {
    match next {
        Some(f) => f.await,
        None => pending().await,
    }
}

impl Driver {
    pub async fn run(self) -> State {
        let _guard = self.stop.clone().drop_guard();
        tokio::select! {
            biased;
            _ = self.stop.cancelled() => State::Closed,
            r = self.drive() => match r {
                Ok(()) | Err(Ed2kError::Kernel(Error::Missing)) => State::Removed,
                Err(Ed2kError::Kernel(Error::Closed)) => State::Closed,
                Err(error) => {self.error("task_failed",error);State::Failed(error)},
            },
        }
    }

    fn publish(&self, state: State, files: &Files) {
        if self.status.send_if_modified(|s| {
            let changed = s.state != state;
            s.state = state;
            s.server = files
                .server
                .as_ref()
                .map(|v| Arc::downgrade(&v.tracking))
                .unwrap_or_default();
            s.kad = files
                .kad
                .as_ref()
                .map(|v| Arc::downgrade(&v.tracking))
                .unwrap_or_default();
            changed
        }) {
            crate::ed2k::diagnostics::record(
                Some(self.task.id()),
                "state",
                false,
                format_args!(
                    "state={state:?} server={} kad={} direct={}",
                    files.server.is_some(),
                    self.config.kad.is_some(),
                    self.config.direct.len()
                ),
            );
            self.h.events.publish();
        }
    }
    fn error(&self, stage: &'static str, e: Ed2kError) {
        if self
            .status
            .send_if_modified(|s| s.last_error.replace(e) != Some(e))
        {
            crate::ed2k::diagnostics::record(
                Some(self.task.id()),
                stage,
                true,
                format_args!("reason={e:?}"),
            );
            self.h.events.publish();
        }
    }

    async fn state(&self, idle: bool) -> Result<State> {
        let id = self.task.id();
        let v = self.h.snapshot(id).await?;
        let t = v.task;
        if v.paused_or_deleting() {
            return Ok(State::Paused);
        }
        let session = self.h.management().session().await?;
        if !session.online {
            return Ok(State::Offline);
        }
        let done = t.download == Download::Completed;
        if t.sharing_finished() {
            return Ok(State::Completed);
        }
        if peer_blocked(&self.h, id, &t, session.slots, self.limits) {
            return Ok(State::Blocked);
        }
        if v.needs_prepare {
            // 缺失文件会撤销已完成状态。同一轮不能用准备前的位图决定完成或发布。
            self.h.management().prepare_task(id).await?;
            return Ok(State::Queued);
        }
        if idle
            && !done
            && t.selected_size == Some(t.verified)
            && self.task.finish_if_ready().await?
        {
            return Ok(State::Queued);
        }
        Ok(if done {
            State::Sharing
        } else {
            State::Downloading
        })
    }

    async fn drive(&self) -> Result<()> {
        let mut changed = Changes::new(&self.h);
        let mut sources = self.task.changes();
        let mut servers = self.h.ed_servers.subscribe();
        let mut epoch = self.h.network().epoch();
        let mut files = Files::default();
        let mut run: Option<crate::network::DownloadSlot> = None;
        let mut slot = None;
        let mut waiting = None;
        let mut peers = Peers::default();
        let mut next = None;
        let mut retry = None;
        let mut exchange = None;
        loop {
            let state = match self.state(peers.idle()).await {
                Ok(State::Queued) => continue,
                Ok(state) => state,
                Err(
                    Ed2kError::Kernel(
                        Error::Paused | Error::Draining | Error::Busy | Error::Deleting,
                    )
                    | Ed2kError::Cancelled,
                ) => {
                    // 快速暂停再继续可能让旧会话仍持有上一轮的写入窗口。
                    peers = Peers::default();
                    tokio::select! {
                        r = changed.changed() => r?,
                        _ = tokio::time::sleep(Duration::from_millis(200)) => {}
                    }
                    continue;
                }
                Err(e) => return Err(e),
            };
            let current = self.h.network().epoch();
            if epoch != current || matches!(state, State::Offline | State::Completed) {
                next = None;
                files = Files::default();
                exchange = None;
                peers = Peers::default();
                retry = None;
                epoch = current;
            }
            if run.as_ref().is_some_and(|r| r.cancelled()) {
                run = None;
                peers = Peers::default();
                exchange = None;
            }
            if state != State::Downloading {
                run = None;
                waiting = None;
                slot = None;
            } else if self.h.network().task_scoped() {
                if run.is_none() {
                    run = self
                        .h
                        .network()
                        .start_download(self.task.id(), crate::Protocol::Ed2k);
                    if run.is_none() {
                        self.publish(State::Queued, &files);
                        changed.changed().await?;
                        continue;
                    }
                }
            } else if slot.is_none() {
                self.publish(State::Queued, &files);
                // 保留排队顺序，收到网络或管理事件时先重新检查任务状态。
                let acquire =
                    waiting.get_or_insert_with(|| Box::pin(self.services.downloads.acquire()));
                tokio::select! {
                    permit=acquire => {
                        slot=Some(permit.map_err(|_|Error::Closed)?);
                        waiting=None;
                    }
                    r=changed.changed()=>r?,
                }
                continue;
            }
            if !matches!(state, State::Downloading | State::Sharing) {
                // 暂停只撤销当前文件的查源权限，保留共享登录和重询时钟。
                next = None;
                peers = Peers::default();
                self.publish(state, &files);
                changed.changed().await?;
                continue;
            }
            if self.config.exchange && exchange.is_none() {
                exchange = Some(
                    self.task
                        .source_exchange(self.config.connection, self.config.allow.clone())
                        .await?,
                );
            }
            if files.kad.as_ref().is_some_and(|s| s.node.is_closed()) {
                files.kad = None;
                next = None;
                retry = None;
            }
            if files
                .server
                .as_ref()
                .is_some_and(|s| s.tracking.server_state() == server::State::Closed)
            {
                files.server = None;
                retry = None;
            }
            if servers.has_changed().unwrap_or(false) {
                servers.borrow_and_update();
                retry = None;
            }
            if retry.is_none_or(|t| t <= Instant::now()) {
                retry = self
                    .services
                    .activate(&mut files, &self.h, &self.task, &self.config)
                    .await
                    .map(|e| {
                        self.error("discovery", e);
                        Instant::now() + Duration::from_secs(5)
                    });
            }
            if epoch != self.h.network().epoch() {
                continue;
            }
            if next.is_none()
                && let Some(k) = &files.kad
            {
                next = Some(lookup(k.tracking.clone(), false));
            }
            self.publish(state, &files);
            let wake = if state == State::Downloading {
                match peers.fill(
                    &self.task,
                    &self.config,
                    &files,
                    self.limits,
                    epoch,
                    self.delivery.as_ref(),
                ) {
                    Ok(at) => at,
                    Err(e) => {
                        self.error("candidates", e);
                        Some(Instant::now() + Duration::from_secs(1))
                    }
                }
            } else {
                // 最后一片提交后双向会话可能仍在上传，等协议层按分享授权收尾。
                None
            };
            tokio::select! {
                r = changed.changed() => r?,
                _ = sources.changed() => {},
                _ = servers.changed(), if files.server.is_none() => { retry = None; },
                _ = server_change(&mut files) => {},
                _ = timer(wake.into_iter().chain(retry).min()) => {},
                r = kad_result(&mut next) => {
                    if let Some(k) = &mut files.kad {
                        next = Some(lookup(k.tracking.clone(),r.is_err()));
                        match r {
                            Ok(report) if matches!(report.action,kad::Action::Search) => k.report = Some(report),
                            Ok(_) | Err(Ed2kError::Timeout) => {},
                            Err(e) => self.error("kad",e),
                        }
                    }
                }
                r = peers.finished(self.limits) => if let Err(e) = r {
                    match e {
                        Ed2kError::Kernel(Error::Storage|Error::InvalidStore|Error::FileChanged|Error::IdExhausted|Error::Closed) => return Err(e),
                        Ed2kError::Cancelled|Ed2kError::Network(NetworkError::RetryAt(_) | NetworkError::Capacity | NetworkError::Stale) => {},
                        _ => self.error("peer",e),
                    }
                }
            }
        }
    }
}
