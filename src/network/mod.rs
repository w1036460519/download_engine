//! N1 网络管理。只在短临界区内分配许可和更新引用，握手、拨号和协商一律在锁外执行。
mod admission;
pub(crate) use admission::DownloadSlot;
use admission::TaskQuotas;
mod capacity;
pub(crate) mod direct;
mod directory;
mod discovery;
pub(crate) const BT_TRACKERS: u8 = 20;
pub(crate) const BT_PEERS: usize = 30;
mod expiry;
#[cfg(test)]
mod fixture;
pub(crate) use expiry::Expiry;
mod kad;
pub(crate) use discovery::{DhtLease, Discovery, DiscoveryKind, Introduction};
pub(crate) use kad::{KadLease, KadRound};
mod planner;
pub(crate) use planner::CallbackAttempt;
mod pool;
mod server;
pub(crate) use server::{ServerAttempt, ServerLease};
mod types;
pub(crate) mod udp;
pub(crate) mod utp;

use crate::{Direction, Error, Protocol, TaskId, controller::Target, transfer::Pool};
pub(crate) use directory::Registration;
pub use directory::SourceStats;
pub use pool::{ChannelLease, Incoming};
use pool::{Connection, Pending, Stream};
pub(crate) use pool::{PeerOperation, PeerStatus};
use std::{
    collections::{HashMap, HashSet, VecDeque},
    net::{IpAddr, SocketAddr},
    sync::{
        Arc, Mutex,
        atomic::{AtomicU64, Ordering},
    },
    time::Duration,
};
use tokio::{sync::Notify, time::Instant};
use tokio_util::sync::CancellationToken;
pub use types::*;

type Result<T> = std::result::Result<T, NetworkError>;

// 库重新打开后任务号可能相同。网络运行期编号在进程内不重用。
fn next_id() -> Result<u64> {
    static NEXT: AtomicU64 = AtomicU64::new(1);
    NEXT.try_update(Ordering::Relaxed, Ordering::Relaxed, |n| n.checked_add(1))
        .map_err(|_| Error::IdExhausted.into())
}

pub(crate) fn address_ok(addr: SocketAddr) -> bool {
    addr.port() != 0
        && !addr.ip().to_canonical().is_unspecified()
        && !addr.ip().to_canonical().is_multicast()
        && !matches!(addr.ip().to_canonical(),IpAddr::V4(ip) if ip.is_broadcast())
}

// 本机、内网和公网的入站证据不能相互替代。
pub(crate) fn ipv4_scope(ip: std::net::Ipv4Addr) -> usize {
    if ip.is_loopback() {
        0
    } else if ip.is_private()
        || ip.is_link_local()
        || matches!(ip.octets(), [100, 64..=127, _, _])
        || ip.is_documentation()
        || matches!(ip.octets(), [198, 18..=19, _, _])
        || !(1..224).contains(&ip.octets()[0])
    {
        1
    } else {
        2
    }
}

// 公网协调服务的候选不能把探测引到本机或局域网。驱动仍要执行应用的地址访问策略。
fn assisted_address_ok(addr: SocketAddr) -> bool {
    let ip = addr.ip().to_canonical();
    address_ok(addr)
        && !ip.is_loopback()
        && match ip {
            IpAddr::V4(ip) => !ip.is_private() && !ip.is_link_local() && ip.octets()[0] != 0,
            IpAddr::V6(ip) => !ip.is_unique_local() && !ip.is_unicast_link_local(),
        }
}

/// 单任务的已连接视图。同一物理连接服务其他任务时，不公开其他任务的信息。
#[derive(Clone, Copy, Debug, Eq, PartialEq, serde::Serialize)]
pub struct ConnectionView {
    pub id: ConnectionId,      // 断开操作使用此编号
    pub path: Path,            // 已验证路径
    pub inbound: bool,         // 是否通过入站接收
    pub peer: Option<PeerRef>, // HTTP 返回 None
    pub downloads: usize,      // 本任务下载通道
    pub uploads: usize,        // 本任务上传通道
}

/// 整个引擎共享的即时用量。每个物理连接只计一次，握手和已连接分别计数。
#[derive(Clone, Copy, Debug, Default, serde::Serialize)]
pub struct Usage {
    pub epoch: u64,          // 当前网络版本
    pub occupied: usize,     // 按 connections 的准入口径计数，含共享服务和在途尝试，重叠项只计一次
    pub sources: usize,      // 候选名额占用量，含仍有通道的过期项
    pub connected: usize,    // 已握手物理连接
    pub streams: usize,      // 使用中的任务通道
    pub draining: usize,     // 仍在释放的尝试，已拨号部分也计入 dialing
    pub dialing: usize,      // 准入占用总数，含未归还的拨号、查询和发现请求
    pub negotiations: usize, // 服务配对中
    pub dht_bound: bool,     // 共享的 DHT 套接字只占一个物理连接名额
    pub kad_bound: bool,     // 共享的 Kad2 端口独立占一个物理名额
    pub kad_queries: usize,  // 在途 UDP 查询，与其他协议共同受拨号和单 IP 上限约束
    pub utp_bound: bool,     // µTP 端口复用，连接额度按独立会话占用
    pub ed2k_server: bool,   // Server 占用一个名额，已计入 dialing 或 connected
    pub discoveries: usize,  // 正在解析、拨号或接收响应的来源发现请求
    pub probes: usize,       // 正在验证协助路径，包含在拨号计数内
    pub inbound: usize,      // 入站握手与已连接入站
    pub recent_dials: usize, // 最近一秒批准的拨号
    pub stale: u64,          // 失效尝试的迟到回执数
}

/// 引擎唯一网络管理器。克隆共享所有资源上限，不延长任务控制器的生命周期。
#[derive(Clone)]
pub struct Network {
    inner: Arc<Mutex<State>>,
    changed: Arc<Notify>,
    signals: tokio::sync::watch::Sender<()>, // 控制意图或网络变化时唤醒正在等重询的驱动
    pool: Pool,
}

struct State {
    activity: Arc<crate::bandwidth::Activity>,
    limits: Option<Limits>,
    policy: Policy,
    epoch: u64,
    online: bool,
    closed: bool,
    sources: directory::Directory,
    expiry: Expiry,
    hints: HashMap<TaskId, CancellationToken>, // 断开连接后仍有效的 ED2K 提示，任务撤销时整体失效
    bt_grants: CancellationToken, // 单独关闭 P2P 时撤销 BT 发现授权，保留 HTTP 网络版本
    dht: Option<CancellationToken>, // 由监听任务退出时释放
    kad: Option<kad::Port>,       // ED2K 协议暂停时保留端口并撤销本轮查询
    utp: [Option<CancellationToken>; 2], // 切换网络后撤销端口及全部会话
    bt_paused: bool,              // 全局或 BT 暂停期间禁止服务和查询
    bt_generation: u64,           // 丢弃暂停前已排队的响应
    ed2k_paused: bool,            // 全局或 ED2K 暂停期间关闭 Server 并禁止重拨
    server_owner: Option<CancellationToken>, // 当前网络唯一的 Server 驱动
    server_link: Option<server::Link>, // 从准入到套接字实际释放一直计费
    discoveries: HashMap<(TaskId, u8), discovery::Request>,
    // 每个受阻的 BT 任务只有一个短期请求，Tracker 和 Peer 共用。
    bt_waiting: VecDeque<(TaskId, Instant)>,
    // 同一任务等待共同邻居应答的数量。只影响该任务的新发现请求，不占物理拨号名额。
    introductions: HashMap<(TaskId, u64), usize>,
    disabled: HashSet<TaskId>,
    privacy: HashMap<TaskId, bool>,
    private_torrents: HashSet<TaskId>, // 由已验证的元数据锁定，通用来源登记不能自行声明授权
    spent: HashMap<[u8; 32], Instant>,
    streams: HashMap<u64, Stream>,
    pending: HashMap<AttemptId, Pending>,
    draining: HashMap<AttemptId, Pending>,
    live: HashMap<ConnectionId, Connection>,
    incoming: HashMap<ConnectionId, pool::Admission>,
    // 共享服务与无任务归属的拨号使用 dials。宿主的普通拨号按任务独立计时。
    quotas: Option<TaskQuotas>,
    dials: VecDeque<Instant>,
    stale: u64,
}

impl State {
    // 同一物理连接可能有上传、下载两条流，详情和数量共用可见性判断。
    fn task_streams(
        &self,
        task: TaskId,
    ) -> impl Iterator<Item = (ConnectionId, &Stream, &Connection)> {
        self.streams
            .values()
            .filter(move |u| u.source.task == task && !u.cancel.is_cancelled())
            .filter_map(|u| {
                let id = u.connection?;
                Some((id, u, self.live.get(&id)?))
            })
    }
}

impl Network {
    pub(crate) fn new(
        changed: Arc<Notify>,
        pool: Pool,
        activity: Arc<crate::bandwidth::Activity>,
    ) -> Self {
        Self {
            changed,
            signals: tokio::sync::watch::channel(()).0,
            pool,
            inner: Arc::new(Mutex::new(State {
                activity,
                limits: None,
                policy: Policy::default(),
                epoch: 1,
                online: true,
                closed: false,
                sources: directory::Directory::default(),
                expiry: Expiry::default(),
                hints: HashMap::new(),
                bt_grants: CancellationToken::new(),
                dht: None,
                kad: None,
                utp: [None, None],
                bt_paused: false,
                bt_generation: 0,
                ed2k_paused: false,
                server_owner: None,
                server_link: None,
                discoveries: HashMap::new(),
                bt_waiting: VecDeque::new(),
                introductions: HashMap::new(),
                disabled: HashSet::new(),
                privacy: HashMap::new(),
                private_torrents: HashSet::new(),
                spent: HashMap::new(),
                streams: HashMap::new(),
                pending: HashMap::new(),
                draining: HashMap::new(),
                live: HashMap::new(),
                incoming: HashMap::new(),
                quotas: None,
                dials: VecDeque::new(),
                stale: 0,
            })),
        }
    }

    /// 首次使用前设置资源边界和网络策略。修改代理会换代，调低容量保留已建立的连接。
    /// 回调预留超过总量、超时无效或代理地址无效时拒绝整个变更。
    pub fn configure(&self, limits: Limits, policy: Policy) -> Result<u64> {
        let now = Instant::now();
        if limits.callback_reserve > limits.inbound.min(limits.connections)
            || [limits.timeout, limits.attempt_timeout, limits.retry]
                .iter()
                .any(|&d| d.is_zero() || now.checked_add(d).is_none())
            || policy.proxy.is_some_and(|p| !address_ok(p.address))
        {
            return Err(Error::InvalidInput.into());
        }
        let mut state = self.inner.lock().unwrap();
        if state.closed {
            return Err(Error::Closed.into());
        }
        if state.limits.is_some() && policy.proxy != state.policy.proxy {
            state.rotate()?;
        } else if !policy.p2p && state.policy.p2p {
            state.cancel_bt_discovery();
            state.invalidate_hints(Target::All);
            state.revoke_ed2k();
            state.cancel_discovery(Target::All, false);
            state.cancel_where(|u| u.source.protocol != Protocol::Http);
            for (_, a) in state.incoming.drain() {
                a.cancel.cancel();
            }
            state
                .sources
                .retain(|src, _| src.protocol == Protocol::Http);
        } else if !policy.assistance && state.policy.assistance {
            state.stop_assisted(None);
        }
        state.policy = policy;
        state.limits = Some(limits);
        state.trim(limits);
        self.wake_discovery();
        Ok(state.epoch)
    }

    /// 切换网卡或 VPN 后调用。旧候选、握手、协商及传输均作废，拨号速率历史保留。
    pub fn network_changed(&self) -> Result<u64> {
        let mut state = self.inner.lock().unwrap();
        if state.closed {
            return Err(Error::Closed.into());
        }
        state.rotate()?;
        self.wake_discovery();
        Ok(state.epoch)
    }

    pub(crate) fn online(&self, online: bool) -> Result<()> {
        let mut state = self.inner.lock().unwrap();
        if state.online != online {
            state.rotate()?;
            state.online = online;
        }
        Ok(())
    }

    pub(crate) fn scope_by_task(&self, slots: usize) {
        self.pool.scope_by_task();
        self.inner.lock().unwrap().quotas = Some(TaskQuotas::new(slots));
    }

    pub(crate) fn task_scoped(&self) -> bool {
        self.pool.task_scoped()
    }

    /// 启动来源发现、解析或票据验证前读取版本。换网后不得沿用旧结果。
    pub fn epoch(&self) -> u64 {
        self.inner.lock().unwrap().epoch
    }

    // 分段下载可能在一秒内用尽拨号次数。按滑动窗口的最早过期时间唤醒，不忙等。
    pub(crate) fn dial_retry(&self) -> Option<Instant> {
        self.retry_for(None)
    }

    pub(crate) fn task_dial_retry(&self, task: TaskId) -> Option<Instant> {
        self.retry_for(Some(task))
    }

    fn retry_for(&self, task: Option<TaskId>) -> Option<Instant> {
        let mut state = self.inner.lock().unwrap();
        state.sweep();
        let limit = state.limits().ok()?.dials_per_second;
        let dials = match (&state.quotas, task) {
            (Some(tasks), Some(id)) => tasks.dials.get(&id)?,
            _ => &state.dials,
        };
        if dials.len() < limit {
            return None;
        }
        dials
            .front()
            .map(|t| *t + std::time::Duration::from_secs(1))
    }

    // 只支持直连。强制代理时在本地解析域名之前拒绝，避免绕行和泄露查询。
    pub(crate) fn direct_http(&self) -> Result<(u64, Limits)> {
        let s = self.inner.lock().unwrap();
        let limits = s.limits()?;
        if s.policy.proxy.is_some() {
            return Err(NetworkError::Policy);
        }
        Ok((s.epoch, limits))
    }

    pub(crate) fn admission_deadline(&self) -> Option<Instant> {
        self.inner
            .lock()
            .unwrap()
            .incoming
            .values()
            .map(|a| a.deadline)
            .min()
    }
    pub(crate) fn expire_admissions(&self) {
        self.inner.lock().unwrap().sweep();
    }

    /// 查询实时额度。返回值不持有连接或任务引用。
    pub fn usage(&self) -> Usage {
        let mut s = self.inner.lock().unwrap();
        s.sweep();
        Usage {
            epoch: s.epoch,
            occupied: s.total(),
            sources: s.sources.occupied(),
            connected: s.live.len() + usize::from(s.server_link.as_ref().is_some_and(|a| a.online)),
            streams: s.streams.len(),
            draining: s.draining.len(),
            dialing: s.dialing(),
            negotiations: s.pending.values().filter(|p| p.address.is_none()).count(),
            dht_bound: s.dht.is_some(),
            kad_bound: s.kad.is_some(),
            kad_queries: s.kad_queries(),
            utp_bound: s.utp.iter().any(Option::is_some),
            ed2k_server: s.server_link.is_some(),
            discoveries: s.discoveries.len(),
            probes: s.probes(),
            inbound: s.inbound_count(),
            recent_dials: s.dials.len()
                + s.quotas
                    .iter()
                    .flat_map(|m| m.dials.values())
                    .map(VecDeque::len)
                    .sum::<usize>(),
            stale: s.stale,
        }
    }

    /// 按任务查询已连接的物理连接，双向通道合并显示。该快照不持有资源。
    pub fn connections(&self, task: TaskId) -> Vec<ConnectionView> {
        let s = self.inner.lock().unwrap();
        let mut items = HashMap::new();
        for (id, u, c) in s.task_streams(task) {
            let item = items.entry(id).or_insert(ConnectionView {
                id,
                path: c.path,
                inbound: c.incoming,
                peer: u.source.peer,
                downloads: 0,
                uploads: 0,
            });
            match u.direction {
                Direction::Download => item.downloads += 1,
                Direction::Upload => item.uploads += 1,
            }
        }
        drop(s);
        let mut views: Vec<_> = items.into_values().collect();
        views.sort_by_key(|view| view.id.0);
        views
    }

    pub(crate) fn connection_count(&self, task: TaskId) -> usize {
        self.inner
            .lock()
            .unwrap()
            .task_streams(task)
            .map(|(id, _, _)| id)
            .collect::<HashSet<_>>()
            .len()
    }

    // 单连接诊断只核对该任务仍持有的通道，避免每次采样都复制并排序整份连接列表。
    pub(crate) fn connection_peer(
        &self,
        task: TaskId,
        id: ConnectionId,
    ) -> std::result::Result<Option<PeerRef>, Error> {
        let state = self.inner.lock().unwrap();
        if !state.live.contains_key(&id) {
            return Err(Error::Stale);
        }
        state
            .streams
            .values()
            .find(|u| u.source.task == task && u.connection == Some(id) && !u.cancel.is_cancelled())
            .map(|u| u.source.peer)
            .ok_or(Error::Stale)
    }

    /// 终止指定物理连接及其全部通道。可指定非零冷却时间以避免立即重拨。
    pub fn disconnect(&self, id: ConnectionId, cooldown: Duration) -> Result<()> {
        let mut s = self.inner.lock().unwrap();
        let until = Instant::now()
            .checked_add(cooldown)
            .ok_or(Error::InvalidInput)?;
        if !s.live.contains_key(&id) {
            return Err(NetworkError::Stale);
        }
        let affected: Vec<_> = s
            .streams
            .values()
            .filter(|u| u.connection == Some(id))
            .map(|u| u.source)
            .collect();
        for src in affected {
            if let Some(binding) = s.sources.get_mut(&src) {
                binding.block_until(until);
            }
        }
        s.cancel_where(|u| u.connection == Some(id));
        Ok(())
    }

    /// 返回连接对应的路径，不返回凭据、文件名或节点地址。
    pub fn path(&self, id: ConnectionId) -> Option<Path> {
        self.inner.lock().unwrap().live.get(&id).map(|c| c.path)
    }

    /// 宿主暂停时撤销整轮联网。直接使用内核的调用方仍可保留已登记的 BT 长连接。
    pub(crate) fn pause(&self, target: Target) -> bool {
        if self.task_scoped() {
            self.cancel_downloads(target);
            self.stop(target, false)
        } else {
            self.drain(target, false, true)
        }
    }

    pub(crate) fn stop(&self, target: Target, uploads: bool) -> bool {
        self.drain(target, uploads, false)
    }

    fn drain(&self, target: Target, uploads: bool, pause: bool) -> bool {
        let mut s = self.inner.lock().unwrap();
        // 不使用任务号豁免所有流，半开连接和未完成握手的尝试仍须撤销。
        let mut retained = HashSet::new();
        if pause {
            for (&id, conn) in &s.live {
                if let Some(signal) = &conn.pause
                    && target.matches(conn.source.task, conn.source.protocol)
                    && !signal.is_closed()
                {
                    signal.send_if_modified(|paused| !std::mem::replace(paused, true));
                    retained.insert(id);
                }
            }
        }
        let matches = |u: &Stream| {
            target.matches(u.source.task, u.source.protocol)
                && (!uploads || u.direction == Direction::Upload)
                && !u.connection.is_some_and(|id| retained.contains(&id))
        };
        s.cancel_where(matches);
        if !uploads {
            s.invalidate_hints(target);
        }
        let kad = s.stop_kad_tasks(target, uploads);
        let ed2k = !uploads
            && matches!(target, Target::All | Target::Protocol(Protocol::Ed2k))
            && s.stop_ed2k();
        s.cancel_discovery(target, uploads)
            || kad
            || ed2k
            || s.streams.values().any(matches)
            || s.draining.values().any(|p| {
                target.matches(p.source.task, p.source.protocol)
                    && (!uploads || p.direction == Direction::Upload)
            })
    }

    pub(crate) fn reconcile(
        &self,
        access: impl Fn(TaskId, Direction) -> std::result::Result<(), Error>,
    ) {
        let mut s = self.inner.lock().unwrap();
        let allowed = |id, direction| access(id, direction).is_ok();
        s.hints.retain(|&id, token| {
            if allowed(id, Direction::Download) {
                return true;
            }
            token.cancel();
            false
        });
        for (&(task, _), request) in &s.discoveries {
            if request.publishing && !allowed(task, Direction::Upload) {
                request.cancel.cancel();
            }
        }
        let mut revoked = false;
        let mut completed = Vec::new();
        for stream in s.streams.values().filter(|u| !u.cancel.is_cancelled()) {
            let result = access(stream.source.task, stream.direction);
            if let Some(signal) = stream
                .connection
                .and_then(|id| s.live.get(&id))
                .and_then(|c| c.pause.as_ref())
                && !signal.is_closed()
            {
                // 各暂停范围相互独立，只有控制器确认所有闸门打开时才继续。
                if result == Err(Error::Paused) {
                    continue;
                }
                if result.is_ok() {
                    signal.send_if_modified(std::mem::take);
                } else if result == Err(Error::Completed)
                    && stream.source.protocol == Protocol::Bt
                    && stream.direction == Direction::Download
                    && allowed(stream.source.task, Direction::Upload)
                {
                    // 最后一片可能由别的连接提交。即使没有预先取得反向使用权，
                    // 活动会话也能在相同的物理连接和流配额内转为做种。
                    completed.push(stream.id);
                    continue;
                }
            }
            if result.is_err() {
                stream.cancel_bound(&s.activity);
                revoked = true;
            }
        }
        if !completed.is_empty() {
            let uploading: HashSet<_> = s
                .streams
                .values()
                .filter(|u| u.direction == Direction::Upload && !u.cancel.is_cancelled())
                .filter_map(|u| u.connection)
                .collect();
            let activity = s.activity.clone();
            for id in completed {
                let stream = s.streams.get_mut(&id).expect("completed BT stream");
                stream.cancel_bound(&activity);
                if stream.connection.is_some_and(|c| !uploading.contains(&c)) {
                    stream.direction = Direction::Upload;
                    stream.cancel = CancellationToken::new();
                }
            }
            revoked = true;
        }
        if revoked {
            s.reap();
        }
    }

    pub(crate) fn forget(&self, id: TaskId) {
        let mut s = self.inner.lock().unwrap();
        s.forget_kad_task(id);
        s.invalidate_hints(Target::Task(id));
        s.sources.retain(|src, _| src.task != id);
        s.disabled.remove(&id);
        s.privacy.remove(&id);
        s.private_torrents.remove(&id);
    }

    pub(crate) fn close(&self) {
        let mut s = self.inner.lock().unwrap();
        s.closed = true;
        self.wake_discovery();
        s.reset();
    }

    /// 仅供独占引擎的运行时在控制器退出后调用。此时不再有新的登记或其他通知消费者。
    /// 关闭信号只发起撤销。等待独立监听器真正归还端口，应用才可用原配置重新启动。
    pub(crate) async fn drain_services(&self) {
        loop {
            {
                let s = self.inner.lock().unwrap();
                debug_assert!(s.closed);
                if s.dht.is_none()
                    && s.utp.iter().all(Option::is_none)
                    && s.kad.is_none()
                    && s.server_owner.is_none()
                {
                    return;
                }
            }
            self.changed.notified().await;
        }
    }
}

impl State {
    fn limits(&self) -> Result<Limits> {
        if self.closed {
            return Err(Error::Closed.into());
        }
        if !self.online {
            return Err(NetworkError::Policy);
        }
        self.limits.ok_or(NetworkError::Policy)
    }
    fn rotate(&mut self) -> Result<()> {
        self.epoch = self.epoch.checked_add(1).ok_or(Error::IdExhausted)?;
        self.reset();
        Ok(())
    }
    fn reset(&mut self) {
        self.invalidate_hints(Target::All);
        self.cancel_bt_discovery();
        self.revoke_ed2k();
        self.cancel_discovery(Target::All, false);
        self.cancel_where(|_| true);
        for (_, a) in self.incoming.drain() {
            a.cancel.cancel();
        }
        self.sources.clear();
        self.expiry = Expiry::default();
    }
    fn sweep(&mut self) {
        let now = Instant::now();
        self.spent.retain(|_, end| *end > now);
        while self
            .dials
            .front()
            .is_some_and(|t| now.duration_since(*t) >= Duration::from_secs(1))
        {
            self.dials.pop_front();
        }
        if let Some(tasks) = &mut self.quotas {
            tasks.dials.retain(|_, times| {
                while times
                    .front()
                    .is_some_and(|at| now.duration_since(*at) >= Duration::from_secs(1))
                {
                    times.pop_front();
                }
                !times.is_empty()
            });
        }
        self.incoming.retain(|_, a| {
            if now >= a.deadline {
                a.cancel.cancel();
            }
            !a.cancel.is_cancelled()
        });
        self.expire_sources(now);
    }
}
