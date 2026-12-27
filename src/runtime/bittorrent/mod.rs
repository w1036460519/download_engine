//! 应用只提供明确授权的来源和本机身份。每个任务仅持有一个发现会话和一组受限的 Peer。
mod driver;
mod peers;
mod ports;
#[cfg(test)]
mod tests;
pub use ports::{BtDht, BtUtp};

use super::Runtime;
use super::jobs;
use crate::{
    EngineHandle, Error, Protocol, TaskId,
    bt::{
        self, BtError, Magnet, MagnetTask, Task, Torrent, bt_log, discovery, pex,
        resume::TrackerSite, tracker,
    },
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
    /// 仅用于获准参与公开发现的磁力任务。x.pe 须通过已配置的全部 Peer 地址策略。
    /// 校验通过后等待应用授权文件。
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
    /// 元数据交换与初始拨号期限。托管的数据连接握手后按请求及空闲时间管理。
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
    /// 已通过完整身份和片层校验的最小种子。缓存命中时，暂停或离线也可以读取并绑定布局。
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

/// 任务来源提示随驱动存活，不随着元数据绑定丢失，也不写入其他任务可复用的种子。
pub(super) struct Attachment {
    bound: Bound,
    /// 已绑定磁链的文件布局来自种子，Tracker 仍来自原磁链。
    bound_magnet: bool,
    explicit: Option<discovery::ExplicitPeers>,
    cached: Option<bt::Metadata>,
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
    fn explicit_peers(&self, source: &BtSource) -> Option<discovery::ExplicitPeers> {
        let magnet = match source {
            BtSource::PublicMagnet { magnet, .. } | BtSource::BoundMagnet { magnet, .. } => magnet,
            BtSource::Torrent { .. } => return None,
        };
        if magnet.peers().is_empty() {
            return None;
        }
        // 磁链只能提供地址。没有宿主授权时不能拨号，多个发现来源的策略不同时从严处理。
        let policies: Vec<_> = [
            self.tracker.as_ref().map(tracker::Client::peer_policy),
            self.dht.as_ref().map(|d| d.peer_policy()),
            self.pex.as_ref().map(|p| p.peer.clone()),
        ]
        .into_iter()
        .flatten()
        .collect();
        if policies.is_empty() {
            return None;
        }
        Some(discovery::ExplicitPeers::new(
            magnet,
            Arc::new(move |addr| policies.iter().all(|allow| allow(addr))),
        ))
    }

    fn validate(&self, source: &BtSource) -> Result<Option<discovery::ExplicitPeers>, BtError> {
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
        let explicit = self.explicit_peers(source);
        if self.tracker.is_none()
            && self.dht.is_none()
            && !explicit
                .as_ref()
                .is_some_and(discovery::ExplicitPeers::allowed)
        {
            return Err(BtError::Unsupported);
        }
        Ok(explicit)
    }
}

impl BtSource {
    /// 在注册驱动前查询本地内容，避免暂停、禁网或没有可用 Peer 时阻塞布局审批。
    /// 损坏或不匹配的内容不能越过完整认证，也不能为本任务添加来源。
    async fn cached_metadata(&self, h: &EngineHandle) -> Result<Option<bt::Metadata>, BtError> {
        let Self::PublicMagnet { magnet, .. } = self else {
            return Ok(None);
        };
        let Some(bytes) = h.cached_metadata(magnet).await? else {
            return Ok(None);
        };
        let parsed = tokio::task::spawn_blocking(move || bt::Metadata::parse(bytes))
            .await
            .map_err(|_| Error::Closed)?;
        let metadata = parsed.map_err(|_| Error::InvalidStore)?;
        let torrent = metadata.torrent();
        magnet.verify(torrent)?;
        // 已确认私有的资源禁止回退到公开发现。
        if torrent.is_private() {
            return Err(BtError::Private);
        }
        if !torrent.trackers().is_empty() {
            return Err(Error::InvalidStore.into());
        }
        Ok(Some(metadata))
    }

    async fn attach(
        self,
        h: &EngineHandle,
        existing: Option<TaskId>,
        paused: bool,
        input: Option<crate::controller::TaskInput>,
    ) -> Result<Bound, BtError> {
        match self {
            Self::Torrent { torrent, entries } => Ok(Bound::Files(match existing {
                Some(id) => torrent.restore(h, id, entries).await?,
                None => torrent.add_with_input(h, entries, paused, input).await?,
            })),
            Self::PublicMagnet { magnet, directory } => Ok(Bound::Pending(
                magnet
                    .attach(h, &directory, paused, existing, input)
                    .await?,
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
                let pending = magnet.attach(h, &directory, false, Some(id), None).await?;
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
        Box<Attachment>,
        Arc<BtConfig>,
        Option<bool>,
        oneshot::Sender<Result<BtTask, BtError>>,
    ),
}

/// 仅恢复站点及通告设置，不产生新的任务、驱动、Peer 或文件授权。
pub enum TrackerInput<'a> {
    Magnet(&'a Magnet, &'a std::path::Path),
    Import(&'a str),
}

/// 重建站点时先确认任务的真实来源和已验证的寻址版本，再读取运行历史。
struct TrackerOrigin {
    private: bool,
    sites: Vec<TrackerSite>,
    swarms: [bool; 2],
}

impl TrackerOrigin {
    fn magnet(magnet: &Magnet) -> Self {
        Self {
            private: false,
            sites: magnet
                .trackers()
                .iter()
                .cloned()
                .map(TrackerSite::magnet)
                .collect(),
            swarms: [
                magnet.info_hash_v1().is_some(),
                magnet.info_hash_v2().is_some(),
            ],
        }
    }

    fn torrent(torrent: &Torrent, bound_magnet: bool) -> Self {
        let mut sites = Vec::new();
        for (tier, group) in torrent.trackers().iter().enumerate() {
            for url in group {
                sites.push(if bound_magnet {
                    TrackerSite::magnet(url.clone())
                } else {
                    TrackerSite::torrent(url.clone(), tier + 1)
                });
            }
        }
        // 私有混合种子只保留一个受信的通告会话。
        let private = torrent.is_private();
        let v1 = torrent.info_hash_v1().is_some();
        let v2 = torrent.info_hash_v2().is_some() && (!private || !v1);
        Self {
            private,
            sites,
            swarms: [v1, v2],
        }
    }

    async fn plan(
        self,
        h: &EngineHandle,
        id: TaskId,
        client: Option<tracker::Client>,
        announce: Option<bool>,
    ) -> Result<Arc<tracker::Plan>, Error> {
        tracker::Plan::load(
            h,
            id,
            self.private,
            client,
            self.sites,
            announce,
            self.swarms,
        )
        .await
    }
}

impl Runtime {
    /// 任务仍离线或暂停时也可以增量更新 Tracker。写回同一份恢复数据，不触发调度。
    pub async fn merge_bt_trackers(
        &self,
        id: TaskId,
        source: TrackerInput<'_>,
        client: Option<tracker::Client>,
        urls: Vec<String>,
        announce: Option<bool>,
    ) -> Result<tracker::UpdateResult, BtError> {
        let h = &self.handle;
        let _guard = h.bt.trackers.configure().await;
        let plan = if let Some(plan) = h.bt.trackers.get(id) {
            plan
        } else {
            match source {
                TrackerInput::Magnet(magnet, dir) => {
                    use crate::integrity::ProofKind;
                    let disk = h.check_p2p_source(id, magnet.key(dir)?, None).await?;
                    let mut origin = TrackerOrigin::magnet(magnet);
                    // 磁链可能只写了一个哈希。离线改配置也要保留绑定后确认的另一版历史。
                    let binding = disk.as_ref().and_then(|d| d.manifest.bt_binding.as_deref());
                    if matches!(binding.and_then(ProofKind::parse), Some(ProofKind::Hybrid)) {
                        origin.swarms = [true, true];
                    }
                    origin.plan(h, id, client, None).await?
                }
                TrackerInput::Import(request) => {
                    let torrent = self
                        .management()
                        .restore_import(id, request.to_owned())
                        .await?;
                    TrackerOrigin::torrent(&torrent, false)
                        .plan(h, id, client, None)
                        .await?
                }
            }
        };
        Ok(plan.update(h, id, urls, announce).await?)
    }

    /// 宿主在绑定成功后中断时，按原始来源和最小种子找回已提交的路径。
    /// 只读，不恢复驱动。省略显式填充及 v2 对齐间隙，保留未选择的真实文件空位。
    pub async fn bound_magnet_outputs(
        &self,
        id: TaskId,
        magnet: &Magnet,
        directory: &std::path::Path,
        torrent: &Torrent,
    ) -> Result<Vec<Option<PathBuf>>, BtError> {
        use crate::storage::Layout;
        if torrent.is_private() || !torrent.trackers().is_empty() {
            return Err(BtError::Private);
        }
        magnet.verify(torrent)?;
        let disk = self
            .handle
            .check_p2p_source(id, magnet.key(directory)?, None)
            .await?
            .ok_or(Error::Conflict)?;
        let manifest = &disk.manifest;
        if manifest.bt_binding.as_deref() != Some(torrent.fingerprint().as_str()) {
            return Err(Error::Conflict.into());
        }
        let Layout::Torrent { entries, .. } = &manifest.layout else {
            return Err(Error::Conflict.into());
        };
        let outputs = entries
            .iter()
            .filter_map(|entry| match entry {
                Entry::Padding(_) => None,
                Entry::Skip(_) => Some(Ok(None)),
                // 原生接口只能表达允许分享的输出，不能通过恢复扩大旧授权。
                Entry::Selected {
                    path, share: true, ..
                } => Some(Ok(Some(path.clone()))),
                _ => Some(Err(BtError::Layout)),
            })
            .collect::<Result<Vec<_>, _>>()?;
        if outputs.len() != torrent.files().iter().filter(|f| !f.padding).count() {
            return Err(BtError::Layout);
        }
        Ok(outputs)
    }

    /// 优先读取当前会话。尚未调度时只查脱敏的历史结果，不加载驱动或触发通告。
    pub async fn bt_trackers(&self, id: TaskId) -> Result<Vec<tracker::TrackerStatus>, Error> {
        let task = self.handle.snapshot(id).await?.task;
        if task.protocol != Protocol::Bt {
            return Err(Error::Unsupported);
        }
        if task.deleting {
            return Ok(tracker::statuses(&self.handle, id));
        }
        tracker::task_statuses(&self.handle, id).await
    }

    /// 仅供本机管理面板。读取任务自己的候选及历史，不启动发现或拨号。
    pub async fn bt_peers(&self, id: TaskId) -> Result<impl serde::Serialize, Error> {
        let task = self.handle.snapshot(id).await?.task;
        if task.protocol != Protocol::Bt {
            return Err(Error::Unsupported);
        }
        if let Some(plan) = self.handle.bt.trackers.get(id) {
            return Ok(plan.peers.lock().unwrap().statuses());
        }
        bt::resume::saved_peers(&self.handle, id).await
    }

    /// 本机面板按站点编号读取脱敏地址，不发起通告。
    pub async fn bt_tracker_endpoints(&self, id: TaskId) -> Result<Vec<String>, Error> {
        tracker::task_endpoints(&self.handle, id).await
    }

    /// 尚未恢复来源的任务没有活跃配置。
    pub fn bt_announce_after_complete(&self, id: TaskId) -> Option<bool> {
        self.handle
            .bt
            .trackers
            .get(id)
            .map(|p| p.announce_after_complete())
    }

    /// 当前配置优先。任务尚未调度时返回保存的通告开关，没有快照时不推断默认值。
    pub async fn saved_bt_announce_after_complete(
        &self,
        id: TaskId,
    ) -> Result<Option<bool>, Error> {
        let task = self.handle.snapshot(id).await?.task;
        if task.protocol != Protocol::Bt {
            return Err(Error::Unsupported);
        }
        let live = self.bt_announce_after_complete(id);
        if live.is_some() || task.deleting {
            return Ok(live);
        }
        tracker::saved_announce(&self.handle, id).await
    }

    /// 对目标任务增量添加公开 Tracker，或独立改变完成后的通告策略。
    pub async fn update_bt_trackers(
        &self,
        id: TaskId,
        urls: Vec<String>,
        announce_after_complete: Option<bool>,
    ) -> Result<tracker::UpdateResult, Error> {
        if self.handle.snapshot(id).await?.task.protocol != Protocol::Bt {
            return Err(Error::Unsupported);
        }
        let _guard = self.handle.bt.trackers.configure().await;
        let plan = self.handle.bt.trackers.get(id).ok_or(Error::Missing)?;
        plan.update(&self.handle, id, urls, announce_after_complete)
            .await
    }

    pub async fn add_bt_with_announce(
        &self,
        source: BtSource,
        config: Arc<BtConfig>,
        paused: bool,
        announce_after_complete: bool,
    ) -> Result<BtTask, BtError> {
        self.attach_bt(
            source,
            config,
            None,
            paused,
            Some(announce_after_complete),
            None,
        )
        .await
    }

    /// 原始来源与首次清单或磁链实例一同建档，后续绑定沿用该记录。
    pub async fn add_bt_with_input(
        &self,
        source: BtSource,
        config: Arc<BtConfig>,
        paused: bool,
        announce_after_complete: bool,
        input: crate::controller::TaskInput,
    ) -> Result<BtTask, BtError> {
        self.attach_bt(
            source,
            config,
            None,
            paused,
            Some(announce_after_complete),
            Some(input),
        )
        .await
    }

    pub async fn add_bt(
        &self,
        source: BtSource,
        config: Arc<BtConfig>,
        paused: bool,
    ) -> Result<BtTask, BtError> {
        self.attach_bt(source, config, None, paused, None, None)
            .await
    }

    /// 恢复从不重放添加。原实例、来源和存储映射必须全部匹配。
    pub async fn restore_bt(
        &self,
        id: TaskId,
        source: BtSource,
        config: Arc<BtConfig>,
    ) -> Result<BtTask, BtError> {
        self.restore_bt_with_announce(id, source, config, None)
            .await
    }

    /// 任务已提交、首次 Tracker 快照尚未写入时，沿用用户添加时的通告设置。
    /// 任何后续通过更新接口保存的选择都优先。
    pub async fn restore_bt_with_announce(
        &self,
        id: TaskId,
        source: BtSource,
        config: Arc<BtConfig>,
        initial: Option<bool>,
    ) -> Result<BtTask, BtError> {
        let fallback =
            if initial.is_some() && self.saved_bt_announce_after_complete(id).await?.is_none() {
                initial
            } else {
                None
            };
        self.attach_bt(source, config, Some(id), false, fallback, None)
            .await
    }

    async fn attach_bt(
        &self,
        source: BtSource,
        config: Arc<BtConfig>,
        existing: Option<TaskId>,
        paused: bool,
        announce: Option<bool>,
        input: Option<crate::controller::TaskInput>,
    ) -> Result<BtTask, BtError> {
        let explicit = config.validate(&source)?;
        let cached = source.cached_metadata(&self.handle).await?;
        let bound_magnet = matches!(&source, BtSource::BoundMagnet { .. });
        let bound = source.attach(&self.handle, existing, paused, input).await?;
        let (tx, rx) = oneshot::channel();
        self.requests
            .send(super::Request::Bt(Request::Attach(
                Box::new(Attachment {
                    bound,
                    bound_magnet,
                    explicit,
                    cached,
                }),
                config,
                announce,
                tx,
            )))
            .await
            .map_err(|_| Error::Closed)?;
        rx.await.map_err(|_| Error::Closed)?
    }

    pub async fn bt_state(&self, id: TaskId) -> Result<BtState, Error> {
        match self.task_status(id).await?.driver {
            super::DriverState::Bt(state) => Ok(state),
            _ => Err(Error::Unsupported),
        }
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
            Request::Attach(attachment, config, announce, tx) => {
                let _ = tx.send(self.attach(h, limits, *attachment, config, announce).await);
            }
        }
    }

    async fn attach(
        &mut self,
        h: &EngineHandle,
        limits: Limits,
        attachment: Attachment,
        config: Arc<BtConfig>,
        announce: Option<bool>,
    ) -> Result<BtTask, BtError> {
        let bound = &attachment.bound;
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
        let origin = match bound {
            Bound::Files(t) => TrackerOrigin::torrent(t.torrent(), attachment.bound_magnet),
            Bound::Pending(t) => TrackerOrigin::magnet(t.magnet()),
        };
        {
            let _guard = h.bt.trackers.configure().await;
            let plan = origin.plan(h, id, config.tracker.clone(), announce).await?;
            plan.peers.lock().unwrap().trim(limits.sources);
            h.bt.trackers.install(id, plan);
        }
        let (approval, incoming) = mpsc::channel(1);
        let metadata = attachment.cached.as_ref().map(bt::Metadata::shared_bytes);
        if let Some(bytes) = &metadata {
            bt_log!("metadata.cache.hit task={} bytes={}", id.1, bytes.len());
        }
        let (publish, status) = watch::channel(Status {
            state: BtState::Queued,
            metadata,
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
            attachment,
            config.clone(),
            publish.clone(),
            incoming,
            self.stop.clone(),
        );
        let task = self.start(id, config, observer, publish, driver.run());
        h.events.publish();
        Ok(task)
    }
}
