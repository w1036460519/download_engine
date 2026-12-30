//! 磁链显式地址、Tracker、DHT 和 PEX 共用候选的实例、网络版本、有效期和撤销检查。
mod session;
use super::{BtError, Config, MagnetTask, Metadata, Task, UtpEndpoint, connect::Route};
use crate::{EngineHandle, TaskId, controller::SourcePhase};
use futures_util::future::join_all;
pub(crate) use session::{ExplicitPeers, Live};
pub use session::{Failure, Report, Session};
use std::{
    collections::HashSet,
    net::SocketAddr,
    sync::{Arc, Mutex},
};
use tokio::time::Instant;
use tokio_util::sync::CancellationToken;

/// 发现的对端进入候选集和建立实际连接前都要检查的地址策略。
pub type PeerPolicy = crate::network::utp::AddressPolicy;

/// 来源的独立开关。所有来源共用任务选定的身份。
#[derive(Clone, Copy, Debug, PartialEq, Eq, PartialOrd, Ord, Hash)]
pub enum Source {
    /// 公开磁链的 x.pe，静态地址没有轮询周期，须通过宿主的 Peer 地址策略。
    Explicit,
    Tracker,
    Dht,
    Pex,
}

#[derive(Clone)]
pub(super) struct Grant {
    pub invitation: Option<Arc<super::pex::Invitation>>, // BEP 55 一次性连接通知，不能作为普通直连授权
    pub source: Source,                                  // 单个会话的授权，不在不同任务之间合并
    pub remote: Option<[u8; 20]>,                        // Tracker 普通列表中的预期握手标识
    pub until: Option<Instant>,                          // 只限制新拨号，显式地址随会话撤销
    pub session: CancellationToken,                      // 关闭发现会话同时撤销关联连接
    pub referral: Option<CancellationToken>, // PEX 最后一个引荐方离开时撤销尚未完成的握手
    pub allow: PeerPolicy,                   // 实际拨号前复查对应来源的地址策略
}

impl Grant {
    fn available(&self, now: Instant) -> bool {
        self.until.is_none_or(|deadline| deadline > now)
            && self.live()
            && self.invitation.as_ref().is_none_or(|t| t.available(now))
    }

    fn live(&self) -> bool {
        !self.session.is_cancelled()
            && !self
                .referral
                .as_ref()
                .is_some_and(CancellationToken::is_cancelled)
    }
    async fn withdrawn(&self) {
        if let Some(referral) = &self.referral {
            tokio::select! {_=self.session.cancelled()=>{},_=referral.cancelled()=>{}}
        } else {
            self.session.cancelled().await
        }
    }
}

// 同一任务、网络和阶段下，同一地址只能有一个候选在拨号或服务。
type Key = (u64, bool, SocketAddr);
type Active = Arc<Mutex<HashSet<Key>>>;
struct Reservation<'a>(&'a Active, Key);
impl Drop for Reservation<'_> {
    fn drop(&mut self) {
        self.0.lock().unwrap().remove(&self.1);
    }
}

/// 绑定任务和网络的候选快照。每条来源独立检查权限和时限，拨号后不自动扩大授权范围。
#[derive(Clone)]
pub struct Peer {
    owner: Owner, // 只允许访问原任务实例

    address: SocketAddr, // 仅合并完全相同的数字地址和端口
    epoch: u64,          // 旧网络上的候选禁止复用
    local: [u8; 20],     // 本机身份必须与发现时相同
    grants: Vec<Grant>,  // 同一地址可同时具有多种相互独立的来源授权
    /// 仅运行时调度的连接回报握手及整片验证结果。
    pub(crate) activity: Option<Arc<Activity>>,
    active: Option<Active>, // 联合发现的所有快照共用，单来源 API 继续独立工作
}

/// 仅连接期间持有，重连复用同一个 Peer 的调度时钟。
pub(crate) struct Activity {
    pub peer: Arc<super::resume::PeerRuntime>,
    pub metadata: Option<Arc<super::MetadataPool>>,
    /// 同一轮只允许尝试一次协调连接。失败后仍要遵守普通直连的退避。
    pub coordinated: std::sync::atomic::AtomicBool,
    pub(super) introduction: std::sync::Mutex<Option<crate::network::Introduction>>,
    pub state: Arc<crate::network::PeerStatus>,
    /// 唯一消费者为此地址的会话。只合并重新评估的机会，不承载消息和块数据。
    pub wakeup: tokio::sync::Notify,
    pub verified: std::sync::atomic::AtomicBool,
}

impl Activity {
    pub fn new(
        peer: Arc<super::resume::PeerRuntime>,
        metadata: Option<Arc<super::MetadataPool>>,
    ) -> Self {
        Self {
            peer,
            metadata,
            coordinated: Default::default(),
            introduction: Default::default(),
            state: Default::default(),
            wakeup: Default::default(),
            verified: Default::default(),
        }
    }
    /// 从 B 的发送队列一直保留到网络层实际发放拨号许可。未能开始时随尝试释放。
    pub(super) fn expect_dial(&self, task: &Task, epoch: u64) {
        self.introduction
            .lock()
            .unwrap()
            .get_or_insert_with(|| task.h.network().awaiting_connect(task.id(), epoch));
    }

    pub(super) fn dialing(&self) {
        self.introduction.lock().unwrap().take();
    }
}

pub(super) struct Origin<'a> {
    pub activity: Option<Arc<Activity>>,
    pub epoch: u64,                        // 拨号绑定的网络版本
    grants: Vec<&'a Grant>,                // 本次通过检查的授权
    _reservation: Option<Reservation<'a>>, // 成功、失败、暂停和丢弃 future 均释放占位
}

impl Origin<'_> {
    pub(super) fn has_pex(&self) -> bool {
        self.grants.iter().any(|g| g.source == Source::Pex)
    }
    pub(super) fn sources(&self) -> Vec<Source> {
        self.grants.iter().map(|g| g.source).collect()
    }
    pub(super) async fn withdrawn(&self) {
        join_all(self.grants.iter().map(|g| g.withdrawn())).await;
    }
    // 已独立核验握手后只受发现会话的撤销约束，早于握手撤回的 PEX 不能成为保活理由。
    pub(super) fn established(&mut self) {
        self.grants.retain(|g| g.live());
    }
    pub(super) async fn closed(&self) {
        join_all(self.grants.iter().map(|g| g.session.cancelled())).await;
    }
}

// 发现会话和候选共享任务，地址、授权和网络版本仍由每个候选独立持有。
#[derive(Clone)]
pub(super) enum Owner {
    Task(Arc<Task>),
    Magnet(Arc<MagnetTask>),
}
impl Owner {
    pub(super) fn task(task: &Task) -> Self {
        Self::Task(Arc::new(task.clone()))
    }

    pub(super) fn magnet(task: &MagnetTask) -> Self {
        Self::Magnet(Arc::new(task.clone()))
    }

    pub(super) fn identity(&self) -> super::InfoHash {
        match self {
            Self::Task(t) => t.torrent().identity(),
            Self::Magnet(t) => t.magnet().identity(),
        }
    }
    // 绑定时只提升仍在原网络、原授权期内的候选，两种发现方式遵循相同约束。
    pub(super) async fn bind(
        &mut self,
        candidates: &mut Vec<Peer>,
        metadata: Metadata,
        entries: Vec<crate::storage::Entry>,
    ) -> super::Result<(Task, Vec<Peer>)> {
        let task = self.bind_task(metadata, entries).await?;
        self.promote(&Arc::new(task.clone()), candidates);
        Ok((task, std::mem::take(candidates)))
    }

    // 只提升同一实例当前网络内仍有有效授权的候选，所有来源共用这条绑定边界。
    pub(super) fn promote(&mut self, task: &Arc<Task>, peers: &mut Vec<Peer>) {
        debug_assert_eq!(self.id(), task.id());
        *self = Owner::Task(task.clone());
        let epoch = task.h.network().epoch();
        peers.retain(|p| p.epoch == epoch && p.current());
        for peer in peers {
            peer.owner = self.clone();
        }
    }

    async fn bind_task(
        &self,
        metadata: Metadata,
        entries: Vec<crate::storage::Entry>,
    ) -> super::Result<Task> {
        let Owner::Magnet(pending) = self else {
            return Err(BtError::Unsupported);
        };
        if metadata.torrent().is_private() {
            return Err(BtError::Private);
        }
        pending.bind(metadata.into_torrent(), entries).await
    }

    pub(super) fn handle(&self) -> &EngineHandle {
        match self {
            Self::Task(t) => &t.h,
            Self::Magnet(m) => &m.h,
        }
    }
    pub(super) fn id(&self) -> TaskId {
        match self {
            Self::Task(t) => t.id(),
            Self::Magnet(m) => m.id(),
        }
    }
    pub(super) fn private(&self) -> bool {
        matches!(self,Self::Task(t) if t.torrent().is_private())
    }
    pub(super) fn phase(&self) -> SourcePhase {
        match self {
            Self::Task(_) => SourcePhase::Transfer,
            Self::Magnet(_) => SourcePhase::Magnet,
        }
    }
}

impl Peer {
    pub(crate) fn piece_delay(&self, invited: bool) -> Option<Instant> {
        match &self.owner {
            Owner::Task(t) => t.delayed_address(self.address, invited),
            Owner::Magnet(_) => None,
        }
    }

    pub(crate) fn merge_sources(&mut self, other: Self) {
        self.grants.retain(|old| {
            old.available(Instant::now())
                && !other.grants.iter().any(|new| new.source == old.source)
        });
        self.grants.extend(other.grants);
    }
    pub(crate) fn task_pex(&self) -> bool {
        self.grants
            .iter()
            .any(|g| g.source == Source::Pex && g.referral.is_none() && g.live())
    }
    pub(crate) fn current(&self) -> bool {
        let now = Instant::now();
        self.grants.iter().any(|g| g.available(now))
    }

    pub(crate) fn has_explicit(&self) -> bool {
        self.grants
            .iter()
            .any(|g| matches!(g.source, Source::Explicit) && g.available(Instant::now()))
    }

    pub(crate) fn invited(&self) -> bool {
        let now = Instant::now();
        self.grants
            .iter()
            .any(|g| g.invitation.is_some() && g.available(now))
    }

    /// 仅用于显示及地址筛选，私有对端的授权随此对象携带。
    pub fn address(&self) -> SocketAddr {
        self.address
    }

    pub(super) fn new(
        owner: Owner,
        address: SocketAddr,
        epoch: u64,
        local: [u8; 20],
        grant: Grant,
    ) -> Self {
        Self {
            owner,
            address: match address {
                SocketAddr::V6(v6) if v6.ip().to_ipv4_mapped().is_some() => {
                    SocketAddr::new(address.ip().to_canonical(), address.port())
                }
                _ => address,
            },
            epoch,
            local,
            grants: vec![grant],
            activity: None,
            active: None,
        }
    }

    fn key(&self) -> Key {
        (
            self.epoch,
            matches!(self.owner, Owner::Magnet(_)),
            self.address,
        )
    }

    /// 返回此快照中仍可用的发现来源。暂停、删除和连接容量由控制器在拨号时另行复核。
    pub fn sources(&self) -> Vec<Source> {
        if self.epoch != self.owner.handle().network().epoch() {
            return Vec::new();
        }
        let mut sources: Vec<_> = self
            .grants
            .iter()
            .filter(|g| g.available(Instant::now()) && (g.allow)(self.address))
            .map(|g| g.source)
            .collect();
        sources.sort_unstable();
        sources.dedup();
        sources
    }

    fn authorize(&self, config: Config) -> super::Result<(Config, Origin<'_>)> {
        self.authorize_route(config, false)
    }

    fn authorize_route(
        &self,
        config: Config,
        invited: bool,
    ) -> super::Result<(Config, Origin<'_>)> {
        if self.epoch != self.owner.handle().network().epoch() {
            return Err(BtError::Cancelled);
        }
        let mut grants = Vec::new();
        let mut denied = false;
        for g in &self.grants {
            if g.invitation.is_some() != invited || !g.available(Instant::now()) {
                continue;
            }
            if !(g.allow)(self.address) {
                denied = true;
                continue;
            }
            if self.local != config.peer_id
                || g.remote
                    .zip(config.expected_peer)
                    .is_some_and(|(a, b)| a != b)
            {
                return Err(BtError::Handshake);
            }
            // 未显式固定身份时，Tracker ID 仅用于过滤自身，不作为握手身份约束。
            grants.push(g);
        }
        if grants.is_empty() {
            return Err(if denied {
                // 撤销后的本地地址策略拒绝不能记成对端身份错误。
                super::bt_log!(
                    "peer.policy stage=authorize reason=address ipv6={}",
                    self.address.is_ipv6()
                );
                crate::network::NetworkError::Policy.into()
            } else {
                BtError::Cancelled
            });
        }
        let reservation = if let Some(active) = &self.active {
            let key = self.key();
            if !active.lock().unwrap().insert(key) {
                return Err(crate::Error::Busy.into());
            }
            Some(Reservation(active, key))
        } else {
            None
        };
        Ok((
            config,
            Origin {
                activity: self.activity.clone(),
                epoch: self.epoch,
                grants,
                _reservation: reservation,
            },
        ))
    }

    /// 对已绑定的文件任务启动一条受控 TCP 会话。必须使用通告时的本机标识。
    pub async fn connect(&self, config: Config, deadline: Instant) -> super::Result<()> {
        self.connect_with(None, config, deadline).await
    }

    /// 从指定 µTP 端口连接此候选。沿用原发现会话的地址授权、版本和撤销条件。
    pub async fn connect_utp(
        &self,
        endpoint: &UtpEndpoint,
        config: Config,
        deadline: Instant,
    ) -> super::Result<()> {
        self.connect_with(Some(endpoint), config, deadline).await
    }

    pub(crate) async fn resume_tcp(
        &self,
        handoff: Box<super::Handoff>,
        config: Config,
        deadline: Instant,
    ) -> super::Result<()> {
        let Owner::Task(task) = &self.owner else {
            return Err(BtError::Unsupported);
        };
        if self.address != handoff.address {
            return Err(BtError::Cancelled);
        }
        let (config, origin) = self.authorize(config)?;
        handoff.resume(task, config, origin, deadline).await
    }

    async fn connect_with(
        &self,
        utp: Option<&UtpEndpoint>,
        config: Config,
        deadline: Instant,
    ) -> super::Result<()> {
        let Owner::Task(task) = &self.owner else {
            return Err(BtError::Unsupported);
        };
        let (config, origin) = self.authorize(config)?;
        task.drive(
            Route::Dial(self.address, utp),
            config,
            deadline,
            Some(origin),
        )
        .await
    }

    /// 直连已经失败才调用。来源快照可能早于 PEX 到达，因此按当前在线的引荐方复核。
    pub(crate) async fn rendezvous(&self, deadline: Instant) -> Option<super::pex::Invitation> {
        let Owner::Task(task) = &self.owner else {
            return None;
        };
        if !self.current()
            || self.epoch != task.h.network().epoch()
            || self.activity.as_ref().is_some_and(|a| a.state.connected())
        {
            return None;
        }
        super::pex::request(task, self.address, deadline, self.activity.as_deref()).await
    }

    /// 打洞只允许一次握手。收到 CONNECT 的 C 使用一次性邀请，A 使用原候选和 B 的答复。
    pub(crate) async fn punch(
        &self,
        endpoint: &UtpEndpoint,
        config: Config,
        deadline: Instant,
        reply: Option<&super::pex::Invitation>,
    ) -> super::Result<()> {
        let Owner::Task(task) = &self.owner else {
            return Err(BtError::Unsupported);
        };
        if let Some(activity) = &self.activity
            && activity
                .coordinated
                .swap(true, std::sync::atomic::Ordering::Relaxed)
        {
            return Err(BtError::Cancelled);
        }
        let (config, origin) = self.authorize_route(config, reply.is_none())?;
        let ticket = reply
            .or_else(|| origin.grants.iter().find_map(|g| g.invitation.as_deref()))
            .ok_or(BtError::Cancelled)?;
        if !ticket.claim() {
            return Err(BtError::Cancelled);
        }
        if reply.is_none()
            && let Some(activity) = &self.activity
        {
            // 被邀请端 C 不经过发起端的等待队列。
            activity.expect_dial(task, self.epoch);
        }
        let round = ticket.round;
        let result = task
            .drive(
                Route::Punch(self.address, endpoint, ticket),
                config,
                deadline,
                Some(origin),
            )
            .await;
        if !self.activity.as_ref().is_some_and(|a| a.state.connected()) {
            if matches!(
                result,
                Err(BtError::Network(crate::network::NetworkError::Capacity))
            ) {
                // 这是失败后的瞬时占用。不能据此把资源不足推断为对方 NAT 失败。
                super::bt_log!(
                    "punch.capacity task={} round={round} usage={:?}",
                    task.id().1,
                    task.h.network().usage()
                );
            }
            super::bt_log!(
                "punch.failed task={} round={round} result={result:?}",
                task.id().1
            );
        }
        result
    }

    /// 为已明确允许公开发现的磁力任务取回元数据。解析出私有标志会拒绝继续。
    pub async fn fetch(&self, config: Config, deadline: Instant) -> super::Result<Metadata> {
        self.fetch_with(None, config, deadline).await
    }

    /// 使用 µTP 获取候选元数据，沿用同一发现会话的授权。
    pub async fn fetch_utp(
        &self,
        endpoint: &UtpEndpoint,
        config: Config,
        deadline: Instant,
    ) -> super::Result<Metadata> {
        self.fetch_with(Some(endpoint), config, deadline).await
    }

    async fn fetch_with(
        &self,
        utp: Option<&UtpEndpoint>,
        config: Config,
        deadline: Instant,
    ) -> super::Result<Metadata> {
        let Owner::Magnet(task) = &self.owner else {
            return Err(BtError::Unsupported);
        };
        let (config, origin) = self.authorize(config)?;
        let result = tokio::select! {
            biased;
            _=origin.closed()=>Err(BtError::Cancelled),
            result=task.fetch_at(self.address,config,deadline,self.epoch,utp,self.activity.as_ref())=>result,
        };
        if result.is_ok() {
            super::bt_log!(
                "metadata.delivered task={} explicit={}",
                task.id().1,
                self.has_explicit()
            );
        }
        result
    }
}
