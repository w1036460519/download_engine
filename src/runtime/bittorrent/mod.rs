//! 应用只提供明确授权的来源和本机身份。每个任务仅持有一个发现会话和一组受限的 Peer。
mod driver;
mod peers;
mod ports;
pub use ports::{BtDht, BtUtp};

use super::Runtime;
use super::jobs;
use crate::{
    EngineHandle, Error, Protocol, TaskId,
    bt::{self, BtError, Magnet, MagnetTask, Task, Torrent, discovery, pex, tracker},
    network::Limits,
    storage::Entry,
};
use std::{path::PathBuf, sync::Arc, time::Duration};
use tokio::{
    sync::{mpsc, oneshot, watch},
    time::Instant,
};

/// 不从磁力的 x.pe、显示名或种子文件名推导网络和文件权限。
pub enum BtSource {
    Torrent {
        torrent: Torrent,
        entries: Vec<Entry>,
    },
    /// 仅用于获准参与公开发现的磁力任务。校验通过后等待应用授权文件。
    PublicMagnet { magnet: Magnet, directory: PathBuf },
    /// 重启后补回已绑定磁力任务的最小种子及原布局。站点仍来自原磁力地址。
    BoundMagnet {
        magnet: Magnet,
        directory: PathBuf,
        torrent: Box<Torrent>,
        entries: Vec<Entry>,
    },
}

/// 再次添加同一实例时复用原 Arc，不能悄悄替换运行中的地址授权。
pub struct BtConfig {
    pub connection: bt::Config,
    pub tracker: Option<tracker::Client>,
    pub dht: Option<Arc<BtDht>>,
    pub pex: Option<pex::Settings>,
    /// 未配置时使用 TCP。BtUtp::new 仅用 µTP，BtUtp::after_tcp 在 TCP 建连失败时启用 µTP。
    pub utp: Option<Arc<BtUtp>>,
    /// 单条 Peer 会话的总时限。持续分享允许在会话结束后选择其它 Peer。
    pub session_timeout: Duration,
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum BtState {
    AwaitingSource,
    Queued,
    Paused,
    Offline,
    Blocked,
    Resolving,
    AwaitingLayout,
    Downloading,
    /// 下载已完成且可以继续提供内容。实际上传及倍率以管理快照为准。
    Seeding,
    /// 下载已完成，分享已停止或没有可授权的片。
    Completed,
    Failed(discovery::Failure),
    Removed,
    Closed,
}

#[derive(Clone)]
pub(super) struct Status {
    state: BtState,
    metadata: Option<Arc<[u8]>>,
    last_error: Option<discovery::Failure>,
}

struct Approval {
    entries: Vec<Entry>,
    reply: oneshot::Sender<Result<(), BtError>>,
}

/// 观察者可自由克隆与释放。暂停、删除、分享策略仍经 Management 提交。
#[derive(Clone)]
pub struct BtTask {
    id: TaskId,
    status: watch::Receiver<Status>,
    approval: mpsc::Sender<Approval>,
}

impl BtTask {
    pub fn id(&self) -> TaskId {
        self.id
    }
    pub fn state(&self) -> BtState {
        self.status.borrow().state
    }
    /// 最近一次来源或 Peer 故障，独立于其它来源是否可用。
    pub fn last_error(&self) -> Option<discovery::Failure> {
        self.status.borrow().last_error
    }
    pub async fn wait_for(
        &mut self,
        mut condition: impl FnMut(&BtState) -> bool,
    ) -> Result<BtState, Error> {
        self.status
            .wait_for(|s| condition(&s.state))
            .await
            .map(|s| s.state)
            .map_err(|_| Error::Closed)
    }
    /// 已通过完整身份和片层校验的最小种子。宿主在确认布局前保管它，供重启恢复。
    pub fn metainfo(&self) -> Option<Arc<[u8]>> {
        self.status.borrow().metadata.clone()
    }
    pub async fn bind_files(&self, entries: Vec<Entry>) -> Result<(), BtError> {
        if self.metainfo().is_none() {
            return Err(Error::Conflict.into());
        }
        let (reply, rx) = oneshot::channel();
        self.approval
            .try_send(Approval { entries, reply })
            .map_err(|e| {
                if matches!(e, mpsc::error::TrySendError::Closed(_)) {
                    Error::Closed
                } else {
                    Error::Busy
                }
            })?;
        rx.await.map_err(|_| Error::Closed)?
    }
}

pub(super) enum Bound {
    Files(Task),
    Pending(MagnetTask),
}
impl Bound {
    fn id(&self) -> TaskId {
        match self {
            Self::Files(t) => t.id(),
            Self::Pending(t) => t.id(),
        }
    }
}

impl BtConfig {
    fn validate(&self, source: &BtSource) -> Result<(), BtError> {
        let id = self.connection.peer_id;
        let now = Instant::now();
        if [self.connection.idle_timeout, self.session_timeout]
            .iter()
            .any(|&d| d.is_zero() || now.checked_add(d).is_none())
        {
            return Err(Error::InvalidInput.into());
        }
        if self.connection.expected_peer == Some(id)
            || self.tracker.as_ref().is_some_and(|c| c.peer_id() != id)
            || self.dht.as_ref().is_some_and(|d| d.peer_id() != id)
            || self.pex.as_ref().is_some_and(|p| p.peer_id != id)
        {
            return Err(BtError::Handshake);
        }
        if let BtSource::Torrent { torrent, .. } = source
            && torrent.is_private()
            && (self.dht.is_some() || self.pex.is_some() || self.tracker.is_none())
        {
            return Err(BtError::Private);
        }
        if self.tracker.is_none() && self.dht.is_none() {
            return Err(BtError::Unsupported);
        }
        Ok(())
    }
}

impl BtSource {
    async fn attach(
        self,
        h: &EngineHandle,
        existing: Option<TaskId>,
        paused: bool,
    ) -> Result<Bound, BtError> {
        match self {
            Self::Torrent { torrent, entries } => Ok(Bound::Files(match existing {
                Some(id) => torrent.restore(h, id, entries).await?,
                None => torrent.add(h, entries, paused).await?,
            })),
            Self::PublicMagnet { magnet, directory } => Ok(Bound::Pending(
                magnet.attach(h, &directory, paused, existing).await?,
            )),
            Self::BoundMagnet {
                magnet,
                directory,
                torrent,
                entries,
            } => {
                let id = existing.ok_or(Error::InvalidInput)?;
                if torrent.is_private() || !torrent.trackers().is_empty() {
                    return Err(BtError::Private);
                }
                let pending = magnet.attach(h, &directory, false, Some(id)).await?;
                if h.snapshot(id).await?.task.selected_size.is_none() {
                    return Err(Error::Conflict.into());
                }
                Ok(Bound::Files(pending.bind(*torrent, entries).await?))
            }
        }
    }
}

pub(super) enum Request {
    Attach(
        Box<Bound>,
        Arc<BtConfig>,
        oneshot::Sender<Result<BtTask, BtError>>,
    ),
    State(TaskId, oneshot::Sender<Result<BtState, Error>>),
}

impl Runtime {
    /// 当前 BT 会话的站点通告结果，查询本身不触发网络操作。
    pub async fn bt_trackers(&self, id: TaskId) -> Result<Vec<tracker::TrackerStatus>, Error> {
        if self.handle.snapshot(id).await?.task.protocol != Protocol::Bt {
            return Err(Error::Unsupported);
        }
        Ok(tracker::statuses(&self.handle, id))
    }

    pub async fn add_bt(
        &self,
        source: BtSource,
        config: Arc<BtConfig>,
        paused: bool,
    ) -> Result<BtTask, BtError> {
        self.attach_bt(source, config, None, paused).await
    }

    /// 恢复从不重放添加。原实例、来源和存储映射必须全部匹配。
    pub async fn restore_bt(
        &self,
        id: TaskId,
        source: BtSource,
        config: Arc<BtConfig>,
    ) -> Result<BtTask, BtError> {
        self.attach_bt(source, config, Some(id), false).await
    }

    async fn attach_bt(
        &self,
        source: BtSource,
        config: Arc<BtConfig>,
        existing: Option<TaskId>,
        paused: bool,
    ) -> Result<BtTask, BtError> {
        config.validate(&source)?;
        let bound = source.attach(&self.handle, existing, paused).await?;
        let (tx, rx) = oneshot::channel();
        self.requests
            .send(super::Request::Bt(Request::Attach(
                Box::new(bound),
                config,
                tx,
            )))
            .await
            .map_err(|_| Error::Closed)?;
        rx.await.map_err(|_| Error::Closed)?
    }

    pub async fn bt_state(&self, id: TaskId) -> Result<BtState, Error> {
        let (tx, rx) = oneshot::channel();
        self.requests
            .send(super::Request::Bt(Request::State(id, tx)))
            .await
            .map_err(|_| Error::Closed)?;
        rx.await.map_err(|_| Error::Closed)?
    }
}

impl jobs::Status for Status {
    type State = BtState;
    type Config = BtConfig;
    type Observer = BtTask;
    fn finish(&mut self, state: BtState) -> bool {
        self.state = state;
        self.metadata = None;
        matches!(state, BtState::Failed(_))
    }
}

pub(super) type Registry = jobs::Jobs<Status>;

impl Registry {
    pub(super) async fn request(&mut self, request: Request, h: &EngineHandle, limits: Limits) {
        match request {
            Request::State(id, tx) => {
                let result = h.snapshot(id).await.and_then(|v| {
                    if v.task.protocol != Protocol::Bt {
                        Err(Error::Unsupported)
                    } else {
                        Ok(self.state(id, BtState::AwaitingSource, BtTask::state))
                    }
                });
                let _ = tx.send(result);
            }
            Request::Attach(bound, config, tx) => {
                let _ = tx.send(self.attach(h, limits, *bound, config).await);
            }
        }
    }

    async fn attach(
        &mut self,
        h: &EngineHandle,
        limits: Limits,
        bound: Bound,
        config: Arc<BtConfig>,
    ) -> Result<BtTask, BtError> {
        let id = bound.id();
        let task = h.snapshot(id).await?.task;
        if task.deleting {
            return Err(Error::Deleting.into());
        }
        if let Some(observer) = self.existing(id, &config)? {
            return Ok(observer);
        }
        if task.selected_size.is_none() != matches!(bound, Bound::Pending(_)) {
            return Err(Error::Conflict.into());
        }
        let (approval, incoming) = mpsc::channel(1);
        let (publish, status) = watch::channel(Status {
            state: BtState::Queued,
            metadata: None,
            last_error: None,
        });
        let observer = BtTask {
            id,
            status,
            approval,
        };
        let driver = driver::Driver::new(
            h.clone(),
            limits,
            bound,
            config.clone(),
            publish.clone(),
            incoming,
            self.stop.clone(),
        );
        Ok(self.start(id, config, observer, publish, driver.run()))
    }
}
