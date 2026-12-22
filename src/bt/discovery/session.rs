//! 单任务联合发现。调用方显式驱动一轮查询，等待中的会话不持有网络额度。
mod live;
use super::{Active, Key, Owner, Peer, Source};
use crate::{
    Error,
    bt::{BtError, MagnetTask, Metadata, Result, Swarm, Task, dht, pex, tracker},
    network::NetworkError,
    storage::Entry,
};
pub(crate) use live::{ExplicitPeers, Live};
use std::collections::{BTreeMap, HashMap};
use tokio::time::Instant;
use tokio_util::sync::CancellationToken;

/// 保留具体机制的错误，以便分别处理退避、控制器撤销和站点拒绝。
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum Failure {
    Disabled, // 未启用该寻址版本的来源
    Tracker(tracker::Failure),
    Dht(dht::Failure),
    Peer(BtError),
}

impl std::fmt::Display for Failure {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        match self {
            Self::Disabled => f.write_str("该来源尚未启用"),
            Self::Tracker(e) => e.fmt(f),
            Self::Dht(e) => e.fmt(f),
            Self::Peer(e) => e.fmt(f),
        }
    }
}
impl std::error::Error for Failure {}

/// 单个机制的本轮结果。使用 Session::peers 取得跨来源去重后的完整候选快照。
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum Report {
    Tracker {
        event: tracker::Event, // 本次确认的通告
        next: Option<Instant>, // 停止后不再重询
    },
    Dht {
        responses: usize, // 直接回应的节点数
        announced: usize, // 成功发布的节点数
        next: Instant,    // 下次查找时间
    },
    Pex, // 引荐或邻居列表发生变化
}

enum Driver {
    Tracker(Box<tracker::Session>),
    Dht(dht::Session),
    Pex(pex::Session),
}

/// 单个任务的发现会话。默认所有机制关闭。每个寻址版本可以独立启停 Tracker 和 DHT。
/// 应用决定何时查找和拨号。释放整个会话会撤销它签发的授权。
pub struct Session {
    owner: Owner,                       // 绑定前后任务实例号保持不变
    local: [u8; 20],                    // 各个活动来源和后续连接必须使用同一个本机标识
    channels: BTreeMap<Source, Driver>, // 最多两套 Tracker、两套 DHT 和一个 PEX
    active: Active,                     // 所有候选快照共用拨号占位
    // 显式地址没有轮询驱动，由托管会话在拨号阶段签发授权。暂停期间保留已建立的连接。
    explicit: Option<(u64, CancellationToken)>,
}

impl Drop for Session {
    fn drop(&mut self) {
        if let Some((_, grant)) = self.explicit.take() {
            grant.cancel();
        }
    }
}

impl Session {
    /// 为文件任务创建空会话。私有资源只允许受信 Tracker。
    pub fn new(task: &Task, peer_id: [u8; 20]) -> Self {
        Self::empty(Owner::Task(task.clone()), peer_id)
    }

    /// 仅适用于已经允许公开发现的磁力地址。绑定前不接受 PEX，私有资源须从可信种子创建。
    pub fn public_magnet(pending: &MagnetTask, peer_id: [u8; 20]) -> Self {
        Self::empty(Owner::Magnet(pending.clone()), peer_id)
    }

    fn empty(owner: Owner, local: [u8; 20]) -> Self {
        Self {
            owner,
            local,
            channels: BTreeMap::new(),
            active: Default::default(),
            explicit: None,
        }
    }

    /// 返回当前注册的来源。换网后需要替换已经失效的 DHT 和 PEX 会话。
    pub fn enabled(&self) -> Vec<Source> {
        self.channels.keys().copied().collect()
    }

    /// 启用指定版本的 Tracker。站点取自原始种子或已批准公开发现的磁力任务。
    pub fn enable_tracker(
        &mut self,
        client: &tracker::Client,
        swarm: Swarm,
    ) -> std::result::Result<(), Failure> {
        if self.local != client.peer_id() {
            return Err(Failure::Peer(BtError::Handshake));
        }
        let source = Source::Tracker(swarm);
        if self.channels.contains_key(&source) {
            return Err(Failure::Tracker(tracker::Failure::Busy));
        }
        let driver = match &self.owner {
            Owner::Task(t) => client.session(t, swarm),
            Owner::Magnet(m) => client.public_magnet(m, swarm),
        }
        .map_err(Failure::Tracker)?;
        self.channels
            .insert(source, Driver::Tracker(Box::new(driver)));
        Ok(())
    }

    /// 复用本引擎已绑定的 DHT 节点。私有任务、错误引擎或标识不匹配时拒绝。
    pub fn enable_dht(
        &mut self,
        node: &dht::Node,
        swarm: Swarm,
    ) -> std::result::Result<(), Failure> {
        if self.owner.private() {
            return Err(Failure::Dht(dht::Failure::Private));
        }
        if self.local != node.peer_id().map_err(Failure::Dht)? {
            return Err(Failure::Peer(BtError::Handshake));
        }
        let source = Source::Dht(swarm);
        if self.channels.contains_key(&source) {
            return Err(Failure::Dht(dht::Failure::Busy));
        }
        let driver = match &self.owner {
            Owner::Task(t) => node.session(t, swarm),
            Owner::Magnet(m) => node.public_magnet(m, swarm),
        }
        .map_err(Failure::Dht)?;
        self.channels.insert(source, Driver::Dht(driver));
        Ok(())
    }

    /// 已绑定的公开任务可以开启 PEX。只对后续建立且标识相符的连接生效。
    pub async fn enable_pex(&mut self, settings: pex::Settings) -> Result<()> {
        self.enable_peer_exchange(settings, None).await
    }

    pub(crate) async fn enable_peer_exchange(
        &mut self,
        settings: pex::Settings,
        punches: Option<bool>,
    ) -> Result<()> {
        let Owner::Task(task) = &self.owner else {
            return Err(BtError::Unsupported);
        };
        if task.torrent().is_private() {
            return Err(BtError::Private);
        }
        if settings.peer_id != self.local {
            return Err(BtError::Handshake);
        }
        if self.channels.contains_key(&Source::Pex) {
            return Err(Error::Conflict.into());
        }
        let driver = pex::Session::configured(task, settings, punches).await?;
        self.channels.insert(Source::Pex, Driver::Pex(driver));
        Ok(())
    }

    /// 立即移除本地来源，不发送网络请求。重复关闭返回 false。其它来源的独立授权保持有效。
    pub fn disable(&mut self, source: Source) -> bool {
        self.channels.remove(&source).is_some()
    }

    /// 主动发送 Tracker 停止事件并移除会话。超时、站点错误或丢弃等待都不保留注册。
    pub async fn stop_tracker(
        &mut self,
        swarm: Swarm,
        deadline: Instant,
    ) -> std::result::Result<(), Failure> {
        let Some(Driver::Tracker(mut t)) = self.channels.remove(&Source::Tracker(swarm)) else {
            return Err(Failure::Disabled);
        };
        t.stop(deadline).await.map_err(Failure::Tracker)
    }

    /// 显式驱动指定来源的一轮操作。总截止时间覆盖退避和暂停。失败时只影响该来源。
    /// 可以丢弃本次等待后切换到其它来源，不启动后台轮询。
    pub async fn next(
        &mut self,
        source: Source,
        deadline: Instant,
    ) -> std::result::Result<Report, Failure> {
        let ch = self.channels.get_mut(&source).ok_or(Failure::Disabled)?;
        let report = ch.advance(deadline).await?;
        if matches!(report, Report::Tracker { next: None, .. }) {
            self.disable(source);
        }
        Ok(report)
    }

    /// 只持久化绑定一次。所有原有查找和通告会话一起转为文件任务，保留各自的时钟和授权。
    /// 校验失败时保持解析期状态。旧的磁力候选不能用于文件下载。
    pub async fn bind(&mut self, metadata: Metadata, entries: Vec<Entry>) -> Result<Task> {
        let task = self.owner.bind_task(metadata, entries).await?;
        for channel in self.channels.values_mut() {
            match channel {
                Driver::Tracker(t) => t.promote(&task),
                Driver::Dht(d) => d.promote(&task),
                Driver::Pex(_) => continue,
            }
        }
        Ok(task)
    }

    /// 只列出当前可拨号的候选。按寻址版本及数字地址去重，数量受当前来源上限约束。
    /// 已暂停时返回空列表，删除、阶段失效或网络策略拒绝时返回错误。
    pub async fn peers(&self) -> Result<Vec<Peer>> {
        let h = self.owner.handle();
        let view = h.snapshot(self.owner.id()).await?;
        if view.task.deleting {
            return Err(Error::Deleting.into());
        }
        if view.task.selected_size.is_none() != matches!(self.owner, Owner::Magnet(_)) {
            return Err(Error::Conflict.into());
        }
        if view.paused_or_deleting() {
            return Ok(Vec::new());
        }
        let (epoch, limit) = h.network().peer_candidates(crate::Protocol::Bt)?;
        let mut batches = Vec::new();
        let mut pex = Vec::new();
        for driver in self.channels.values() {
            match driver {
                Driver::Tracker(t) => batches.push(t.candidates.as_slice()),
                Driver::Dht(d) => batches.push(d.candidates.as_slice()),
                Driver::Pex(p) => match p.peers() {
                    Err(BtError::Network(NetworkError::Stale) | BtError::Cancelled) => continue,
                    r => pex = r?,
                },
            }
        }
        batches.push(&pex);
        Ok(Self::merge(&self.active, batches, epoch, limit, false))
    }

    // 轮流取每种来源中的下一项。达到数量上限后仍要合并已有地址的其它授权。
    fn merge(
        reservations: &Active,
        batches: Vec<&[Peer]>,
        epoch: u64,
        limit: usize,
        include_active: bool,
    ) -> Vec<Peer> {
        let mut indices: HashMap<Key, usize> = HashMap::new();
        let mut peers: Vec<Peer> = Vec::new();
        let mut queues: Vec<_> = batches.into_iter().map(<[Peer]>::iter).collect();
        // 运行时需要保留正在连接的地址，连接退出后仍可依据最新授权调度。
        let active = (!include_active).then(|| reservations.lock().unwrap().clone());
        while !queues.is_empty() {
            queues.retain_mut(|q| {
                let Some(peer) = q.next() else {
                    return false;
                };
                let key = peer.key();
                if peer.epoch != epoch || active.as_ref().is_some_and(|set| set.contains(&key)) {
                    return true;
                }
                let existing = indices.get(&key);
                if existing.is_none() && peers.len() >= limit {
                    return true;
                }
                let mut peer = peer.clone();
                peer.grants
                    .retain(|g| g.available(Instant::now()) && (g.allow)(peer.address));
                if peer.grants.is_empty() {
                    return true;
                }
                if let Some(i) = existing {
                    peers[*i].grants.extend(peer.grants);
                } else {
                    indices.insert(key, peers.len());
                    peer.active = Some(reservations.clone());
                    peers.push(peer);
                }
                true
            });
        }
        peers
    }
}
