//! 连接与流分别计量。每个任务、方向独占一个可撤销使用权，最后一个引用退出时通知控制器。
use super::*;
use crate::controller::Lease;

pub(super) struct Stream {
    pub id: u64,
    pub source: Source,
    pub direction: Direction,
    pub cancel: CancellationToken,
    pub attempt: Option<AttemptId>,
    pub connection: Option<ConnectionId>,
    pub error: Option<NetworkError>,
    pub fallback: bool,
}

impl Stream {
    // 与 Network::connections 的可见条件一致。尚在拨号、或已被撤销的流不改变连接详情。
    fn visible(&self) -> bool {
        self.connection.is_some() && !self.cancel.is_cancelled()
    }

    pub(super) fn cancel_bound(&self, activity: &crate::bandwidth::Activity) {
        if self.visible() {
            activity.task(self.source.task);
        }
        self.cancel.cancel();
    }
}

pub(super) struct Pending {
    pub exclusive: bool,
    pub callback_wait: bool, // 原生回调信令，实际 TCP 对端在握手时核对
    pub source: Source,
    pub direction: Direction,
    pub connection: ConnectionId,
    pub path: Path,
    pub address: Option<SocketAddr>,
    pub started: Instant,
    pub deadline: Instant,
    pub cancel: CancellationToken,
    pub done: CancellationToken,
}
/// 状态在同一把短锁内更新。只有已连接且空闲的会话可以被竞争回收。
#[derive(Default, Debug, Clone, Copy, PartialEq, Eq)]
enum ConnectionState {
    #[default]
    Disconnected,
    Connecting,
    Connected,
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(crate) enum PeerOperation {
    Connect,
    Metadata,
    Download,
}

#[derive(Default, Debug, Clone, Copy, PartialEq, Eq)]
enum RunState {
    #[default]
    Idle,
    Running(PeerOperation),
}

#[derive(Default)]
struct PeerState {
    connection: ConnectionState,
    run: RunState,
    idle_from: Option<Instant>,
    interested: bool,
    delivered: bool,
    choked: bool,
}

#[derive(Default)]
pub(crate) struct PeerStatus(Mutex<PeerState>);

impl PeerStatus {
    pub(crate) fn connecting(&self) {
        *self.0.lock().unwrap() = PeerState {
            connection: ConnectionState::Connecting,
            run: RunState::Running(PeerOperation::Connect),
            ..Default::default()
        };
    }
    pub(crate) fn disconnect(&self) {
        *self.0.lock().unwrap() = PeerState::default();
    }
    pub(crate) fn connected(&self) -> bool {
        self.0.lock().unwrap().connection == ConnectionState::Connected
    }
    pub(crate) fn established(&self, now: Instant) {
        *self.0.lock().unwrap() = PeerState {
            connection: ConnectionState::Connected,
            run: RunState::Idle,
            idle_from: Some(now),
            choked: true,
            ..Default::default()
        };
    }
    pub(super) fn reclaimable(&self, now: Instant) -> Option<(Instant, bool)> {
        let s = self.0.lock().unwrap();
        if s.connection != ConnectionState::Connected || s.run != RunState::Idle {
            return None;
        }
        let since = s.idle_from?;
        let seconds = match (s.interested, s.choked, s.delivered) {
            (false, _, _) => 10,
            (true, true, true) => 120,
            _ => 60,
        };
        (now.saturating_duration_since(since) >= Duration::from_secs(seconds))
            .then_some((since, s.choked))
    }
    pub(crate) fn interest(&self, want: bool) {
        let mut s = self.0.lock().unwrap();
        if want && !s.interested && s.run == RunState::Idle {
            s.idle_from = Some(Instant::now());
        }
        s.interested = want;
    }
    pub(crate) fn delivered(&self) {
        self.0.lock().unwrap().delivered = true;
    }
    pub(crate) fn idle(&self, choked: bool) {
        let mut s = self.0.lock().unwrap();
        // 从操作结束或首次进入 Choke 开始保护。重复 Choke 不续期。
        if s.run != RunState::Idle || (s.interested && choked && !s.choked) {
            s.idle_from = Some(Instant::now());
        }
        s.run = RunState::Idle;
        s.choked = choked;
    }
    pub(crate) fn is_running(&self) -> bool {
        matches!(self.0.lock().unwrap().run, RunState::Running(_))
    }
    pub(crate) fn running(&self, op: PeerOperation) {
        let mut s = self.0.lock().unwrap();
        s.run = RunState::Running(op);
        s.idle_from = None;
    }
}
pub(super) struct BtPeer {
    pub identity: [u8; 20],
    pub status: Arc<PeerStatus>,
    pub conn: u32,
}
pub(super) struct Connection {
    pub bt: Option<BtPeer>,
    /// 托管连接的双向流共享同一暂停状态。
    pub pause: Option<tokio::sync::watch::Sender<bool>>,
    pub source: Source,
    pub address: SocketAddr,
    pub path: Path,
    pub incoming: bool,
    pub capacity: usize,
    pub cancel: CancellationToken,
}
pub(super) struct Admission {
    pub protocol: Option<Protocol>, // 共享端口在文件握手前也要响应协议暂停
    pub address: SocketAddr,
    pub callback: Option<AttemptId>,
    pub deadline: Instant,
    pub cancel: CancellationToken,
}

/// 任务通道引用。托管 BT 会话可以暂停并保留连接，删除或关闭仍需等待全部引用释放。
#[derive(Clone)]
#[must_use]
pub struct ChannelLease {
    // 反向上传未能抢到第二个槽位时，完成后的会话可原位接管原槽位。
    // 旧下载副本仍持有已撤销的令牌，不能获得新方向的使用权。
    pub(super) slot: Arc<Grant>,
    pub(super) direction: Direction,
    cancel: CancellationToken,
}
pub(super) struct Grant {
    pub net: Network,
    pub id: u64,
    pub source: Source,
}
impl Drop for Grant {
    fn drop(&mut self) {
        let mut state = self.net.inner.lock().unwrap();
        let departed = state.streams.remove(&self.id);
        let incoming = state.quotas.is_some()
            && departed
                .as_ref()
                .and_then(|u| u.connection)
                .and_then(|id| state.live.get(&id))
                .is_some_and(|c| c.incoming);
        if departed.is_some_and(|u| u.visible()) {
            state.activity.task(self.source.task);
        }
        // 换网、撤权或关闭时来源表可能已先行清空。
        if let Some(b) = state.sources.get_mut(&self.source) {
            b.channels -= 1;
            if b.channels == 0 && (b.temporary || b.spec.expires <= Instant::now()) {
                state.sources.remove(&self.source);
            }
        }
        state.reap();
        drop(state);
        self.net.changed.notify_one();
        if incoming {
            self.net.wake_discovery();
        }
    }
}
impl ChannelLease {
    /// 只接管控制器已按分享策略转向的托管 BT 流，不自行授权，也不产生新连接。
    pub(crate) fn completed_bt_upload(&self) -> Option<Self> {
        if self.direction != Direction::Download || self.slot.source.protocol != Protocol::Bt {
            return None;
        }
        let state = self.slot.net.inner.lock().unwrap();
        let stream = state.streams.get(&self.slot.id)?;
        (stream.direction == Direction::Upload && !stream.cancel.is_cancelled()).then(|| Self {
            slot: self.slot.clone(),
            direction: Direction::Upload,
            cancel: stream.cancel.clone(),
        })
    }

    /// 托管 BT 会话在开始收发正文前登记。未完成握手的连接和底层独立调用仍随暂停关闭。
    pub(crate) fn retain_bt(&self) -> Result<tokio::sync::watch::Receiver<bool>> {
        let mut state = self.slot.net.inner.lock().unwrap();
        if self.slot.source.protocol != Protocol::Bt || self.is_cancelled() {
            return Err(NetworkError::Stale);
        }
        let id = state
            .streams
            .get(&self.slot.id)
            .and_then(|s| s.connection)
            .ok_or(NetworkError::Stale)?;
        let link = state.live.get_mut(&id).ok_or(NetworkError::Stale)?;
        if link.source != self.slot.source || link.pause.is_some() {
            return Err(NetworkError::Policy);
        }
        let (tx, rx) = tokio::sync::watch::channel(false);
        link.pause = Some(tx);
        Ok(rx)
    }

    /// 握手完成后在同一把锁内查重并登记。并发入站和出站保留较大 ID 发起的一条。
    pub(crate) fn register_bt(
        &self,
        local: [u8; 20],
        identity: [u8; 20],
        conn: u32,
        status: Arc<PeerStatus>,
    ) -> Result<()> {
        let mut s = self.slot.net.inner.lock().unwrap();
        let id = s
            .streams
            .get(&self.slot.id)
            .and_then(|u| u.connection)
            .ok_or(NetworkError::Stale)?;
        let link = s.live.get(&id).ok_or(NetworkError::Stale)?;
        if self.is_cancelled() || link.source.protocol != Protocol::Bt {
            return Err(NetworkError::Stale);
        }
        let task = link.source.task;
        let incoming = link.incoming;
        let addr = link.address;
        let prior = s.live.iter().find_map(|(&other, c)| {
            let b = c.bt.as_ref()?;
            (other != id
                && c.source.task == task
                && (b.identity == identity
                    || (c.address.port() == addr.port()
                        && c.address.ip().to_canonical() == addr.ip().to_canonical())))
            .then_some((other, c.incoming, b.identity))
        });
        if let Some((other, was_incoming, old)) = prior {
            if old != identity || incoming == was_incoming || incoming != (local < identity) {
                return Err(NetworkError::Policy);
            }
            s.cancel_where(|u| u.connection == Some(other));
        }
        status.established(Instant::now());
        s.live.get_mut(&id).ok_or(NetworkError::Stale)?.bt = Some(BtPeer {
            identity,
            status,
            conn,
        });
        Ok(())
    }

    pub(crate) fn wake_discovery(&self) {
        self.slot.net.wake_discovery();
    }

    // 只有已握手的下载通道能登记来源提示。撤销令牌不持有连接或传输名额。
    pub(crate) fn ed2k_hints(&self) -> Result<CancellationToken> {
        let mut state = self.slot.net.inner.lock().unwrap();
        if self.direction != Direction::Download
            || self.slot.source.protocol != Protocol::Ed2k
            || self.is_cancelled()
            || !state
                .streams
                .get(&self.slot.id)
                .is_some_and(|s| s.connection.is_some())
        {
            return Err(NetworkError::Stale);
        }
        Ok(state
            .hints
            .entry(self.slot.source.task)
            .or_default()
            .clone())
    }

    // P2P 的两个方向使用同一个套接字。上传先通过控制器的独立授权，再绑定到指定物理连接。
    // 该连接由驱动独占，普通复用仍然只有一个入口，不能让其他会话接管套接字。
    pub(crate) fn join_download(&self, download: &Self) -> Result<()> {
        if !Arc::ptr_eq(&self.slot.net.inner, &download.slot.net.inner)
            || self.slot.source != download.slot.source
            || self.slot.source.protocol == Protocol::Http
            || self.direction != Direction::Upload
            || download.direction != Direction::Download
        {
            return Err(NetworkError::Policy);
        }
        let mut s = self.slot.net.inner.lock().unwrap();
        let id = s
            .streams
            .get(&download.slot.id)
            .and_then(|u| u.connection)
            .ok_or(NetworkError::Stale)?;
        if self.is_cancelled() || download.is_cancelled() || !s.live.contains_key(&id) {
            return Err(NetworkError::Stale);
        }
        if s.limits()?.streams_per_connection < 2
            || s.streams.values().any(|u| {
                u.id != download.slot.id && u.connection == Some(id) && !u.cancel.is_cancelled()
            })
        {
            return Err(NetworkError::Capacity);
        }
        let stream = s
            .streams
            .get_mut(&self.slot.id)
            .ok_or(NetworkError::Stale)?;
        if stream.attempt.is_some() || stream.connection.is_some() {
            return Err(NetworkError::Stale);
        }
        stream.connection = Some(id);
        s.activity.task(self.slot.source.task);
        Ok(())
    }

    /// 获取当前物理连接编号。未连接、取消或已断开时返回 None。
    pub fn connection(&self) -> Option<ConnectionId> {
        let s = self.slot.net.inner.lock().unwrap();
        s.streams
            .get(&self.slot.id)
            .and_then(|u| u.connection)
            .filter(|id| s.live.contains_key(id) && !self.is_cancelled())
    }
    /// 检查当前任务使用权是否已失效。
    pub fn is_cancelled(&self) -> bool {
        self.cancel.is_cancelled()
    }
    /// 等待撤销通知，之后驱动应停止本流并释放所有引用。
    pub async fn cancelled(&self) {
        self.cancel.cancelled().await
    }
    /// 关联同一控制器、任务和方向的正文名额，自动套用 Peer 限速。名额随通道一起撤销。
    pub fn bind(&self, mut lease: Lease) -> Result<Lease> {
        if !lease.pool.same(&self.slot.net.pool)
            || lease.run.task_id() != self.slot.source.task
            || lease.run.downloading() != (self.direction == Direction::Download)
            || lease.is_cancelled()
            || self.connection().is_none()
        {
            return Err(NetworkError::Stale);
        }
        lease
            .run
            .bind_channel(self.clone(), self.slot.source.peer.map(|p| p.id))?;
        Ok(lease)
    }
}

/// 入站握手占用的许可。握手失败直接释放，成功时交给 accept。
#[must_use]
pub struct Incoming {
    net: Network,
    id: ConnectionId,
    cancel: CancellationToken,
    deadline: Instant,
}
impl Drop for Incoming {
    fn drop(&mut self) {
        if let Some(a) = self.net.inner.lock().unwrap().incoming.remove(&self.id) {
            a.cancel.cancel();
        }
    }
}
impl Incoming {
    /// 返回驱动保存入站套接字的编号。
    pub fn id(&self) -> ConnectionId {
        self.id
    }
    /// 返回握手时限，超时不得继续握手。
    pub fn deadline(&self) -> Instant {
        self.deadline
    }
    /// 返回关闭通知，接入成功后同样有效。驱动响应取消并关闭套接字。
    pub fn cancellation(&self) -> CancellationToken {
        self.cancel.child_token()
    }
    /// 将已握手的入站连接交给对应任务。已有通道胜出时丢弃重复入站并返回胜者编号。
    pub fn accept(self, channel: &ChannelLease, handshake: Handshake) -> Result<ConnectionId> {
        self.accept_path(channel, handshake, Path::Tcp)
    }
    pub(crate) fn accept_path(
        self,
        channel: &ChannelLease,
        handshake: Handshake,
        direct: Path,
    ) -> Result<ConnectionId> {
        if !Arc::ptr_eq(&self.net.inner, &channel.slot.net.inner) {
            return Err(NetworkError::Stale);
        }
        let mut s = self.net.inner.lock().unwrap();
        s.sweep();
        let a = s.incoming.get(&self.id).ok_or(NetworkError::Stale)?;
        let source = channel.slot.source;
        let u = s.streams.get(&channel.slot.id).ok_or(NetworkError::Stale)?;
        if channel.is_cancelled()
            || u.cancel.is_cancelled()
            || a.callback.is_some() && a.callback != u.attempt
        {
            return Err(NetworkError::Stale);
        }
        let b = s.sources.get(&source).ok_or(NetworkError::Stale)?;
        b.eligible()?;
        if b.spec.endpoint != handshake.endpoint
            || source.protocol == Protocol::Http
            || handshake.node.is_some()
        {
            return Err(NetworkError::Failed(Failure::Credentials));
        }
        // 内部驱动必须提交与批准的回调路径相同的握手。公共 accept 仍须证明原目标地址或身份。
        let callback = a
            .callback
            .and_then(|id| s.pending.get(&id))
            .filter(|p| p.callback_wait)
            .map(|p| p.path);
        if callback != direct.callback().then_some(direct) {
            return Err(NetworkError::Failed(Failure::Credentials));
        }
        if callback.is_none()
            && source.peer.is_some()
            && !b.spec.routes.iter().any(|r| r.address == a.address)
            && !matches!(
                handshake.endpoint,
                Endpoint::Bt {
                    verified: Some(_),
                    ..
                } | Endpoint::Ed2k {
                    verified: Some(_),
                    ..
                }
            )
        {
            return Err(NetworkError::Failed(Failure::Credentials));
        }
        if let Some(id) = u.connection {
            return Ok(id);
        }
        if channel.direction == Direction::Download
            && let Some(q) = &s.quotas
            && !q
                .running
                .iter()
                .any(|(id, _, stop)| *id == source.task && !stop.is_cancelled())
        {
            return Err(NetworkError::Capacity);
        }
        let pending = u.attempt;
        s.check_task(source.task, pending, None, source.protocol == Protocol::Bt)?;
        let a = s.incoming.remove(&self.id).ok_or(NetworkError::Stale)?;
        let path = a
            .callback
            .and_then(|id| s.pending.get(&id))
            .map_or(direct, |p| p.path);
        let c = Connection {
            bt: None,
            pause: None,
            source,
            address: a.address,
            path,
            incoming: true,
            capacity: handshake.streams.get(),
            cancel: a.cancel,
        };
        s.publish(self.id, c, pending, channel.slot.id);
        Ok(self.id)
    }
}

impl Network {
    pub(crate) fn claim(
        &self,
        source: Source,
        direction: Direction,
        download: Option<&ChannelLease>,
    ) -> Result<ChannelLease> {
        let mut s = self.inner.lock().unwrap();
        let limits = s.limits()?;
        s.sweep();
        let b = s.sources.get(&source).ok_or(NetworkError::Stale)?;
        // 地址到期只禁止新连接。反向上传必须绑定仍存活的同一任务、同一来源的下载连接。
        if !(download.is_some()
            && source.protocol == Protocol::Bt
            && direction == Direction::Upload
            && b.spec.expires <= Instant::now())
        {
            b.eligible()?;
        }
        if source.protocol == Protocol::Http && direction == Direction::Upload {
            return Err(NetworkError::Policy);
        }
        if limits.streams_per_connection == 0
            || s.streams
                .values()
                .filter(|u| u.source.task == source.task)
                .count()
                >= limits.task_streams
        {
            return Err(NetworkError::Capacity);
        }
        // ED2K 原生节点的块请求同一时刻只属于一个文件。
        if source.protocol == Protocol::Ed2k
            && direction == Direction::Download
            && s.streams.values().any(|u| {
                u.direction == direction
                    && u.source.peer == source.peer
                    && u.source.task != source.task
            })
        {
            return Err(NetworkError::Capacity);
        }
        let id = next_id()?;
        let cancel = CancellationToken::new();
        s.sources
            .get_mut(&source)
            .ok_or(NetworkError::Stale)?
            .channels += 1;
        s.streams.insert(
            id,
            Stream {
                id,
                source,
                direction,
                cancel: cancel.clone(),
                connection: None,
                attempt: None,
                error: None,
                fallback: false,
            },
        );
        drop(s);
        let channel = ChannelLease {
            slot: Arc::new(Grant {
                net: self.clone(),
                id,
                source,
            }),
            direction,
            cancel,
        };
        if let Some(main) = download {
            channel.join_download(main)?;
        }
        Ok(channel)
    }

    /// 入站握手前申请物理连接许可。仅匹配本网络在途 ED2K 回调的请求可用预留名额。
    pub fn inbound(&self, address: SocketAddr, callback: Option<AttemptId>) -> Result<Incoming> {
        self.inbound_for(address, callback, None)
    }

    pub(crate) fn inbound_for(
        &self,
        address: SocketAddr,
        callback: Option<AttemptId>,
        protocol: Option<Protocol>,
    ) -> Result<Incoming> {
        let mut s = self.inner.lock().unwrap();
        let l = s.limits()?;
        s.sweep();
        if protocol.is_some_and(|p| s.peer_paused(p))
            || !address_ok(address)
            || !s.policy.p2p
            || s.policy.proxy.is_some()
        {
            return Err(NetworkError::Policy);
        }
        let mut deadline = Instant::now() + l.attempt_timeout;
        if let Some(id) = callback {
            let p = s.pending.get(&id).ok_or(NetworkError::Stale)?;
            if !p.path.callback()
                || p.deadline <= Instant::now()
                || s.incoming.values().any(|a| a.callback == callback)
            {
                return Err(NetworkError::Stale);
            }
            deadline = deadline.min(p.deadline);
        }
        let reserved = if callback.is_some() {
            0
        } else {
            s.remaining_reserve(l, true)
        };
        if s.quotas.is_none() && callback.is_none() && l.per_ip > 0 {
            let capacity = s.ordinary_capacity(l);
            let ip = (s.address_count(address.ip(), None) >= l.per_ip).then_some(address.ip());
            s.release_paused(capacity, ip, Some(l.inbound - reserved));
        }
        // 未识别任务前限制并发握手。已识别的入站连接只占所属任务的 Peer 配额。
        let incoming = if s.quotas.is_some() {
            s.incoming.len()
        } else {
            s.inbound_count()
        };
        if incoming >= l.inbound - reserved
            || (callback.is_none() && s.total() >= s.ordinary_capacity(l))
            || s.address_count(address.ip(), callback) >= l.per_ip
        {
            return Err(NetworkError::Capacity);
        }
        let id = ConnectionId(next_id()?);
        let cancel = CancellationToken::new();
        s.incoming.insert(
            id,
            Admission {
                protocol,
                address,
                callback,
                deadline,
                cancel: cancel.clone(),
            },
        );
        self.changed.notify_one();
        Ok(Incoming {
            net: self.clone(),
            id,
            cancel,
            deadline,
        })
    }
}

impl State {
    pub(super) fn revoke_handshakes(&mut self, protocol: Protocol) {
        self.incoming.retain(|_, pending| {
            if pending.protocol == Some(protocol) {
                pending.cancel.cancel();
                return false;
            }
            true
        });
    }

    pub(super) fn cancel_where(&mut self, matches: impl Fn(&Stream) -> bool) {
        for u in self.streams.values().filter(|u| matches(u)) {
            u.cancel_bound(&self.activity);
        }
        self.reap();
    }
    pub(super) fn reap(&mut self) {
        // 连接及在途握手属于所有使用者。原任务退出后不能继续依赖它的来源记录。
        let mut live = HashMap::new();
        let mut pending = HashMap::new();
        for u in self.streams.values().filter(|u| !u.cancel.is_cancelled()) {
            let earliest = |v: &mut Source| {
                if u.source.serial < v.serial {
                    *v = u.source;
                }
            };
            if let Some(id) = u.connection {
                live.entry(id).and_modify(earliest).or_insert(u.source);
            }
            if let Some(id) = u.attempt {
                let owner = pending.entry(id).or_insert((u.source, u.direction));
                if u.source.serial < owner.0.serial {
                    *owner = (u.source, u.direction);
                }
            }
        }
        self.live.retain(|id, c| {
            if let Some(source) = live.get(id) {
                c.source = *source;
            } else {
                c.cancel.cancel();
                return false;
            }
            true
        });
        // 取消令牌只表示已要求退出。旧驱动 future 被释放后才能再次发放这份许可。
        for (id, p) in self.pending.extract_if(|id, p| {
            if let Some((source, direction)) = pending.get(id) {
                p.source = *source;
                p.direction = *direction;
                false
            } else {
                true
            }
        }) {
            p.cancel.cancel();
            p.done.cancel();
            self.draining.insert(id, p);
        }
        self.incoming.retain(|_, a| {
            if a.callback.is_some_and(|id| !pending.contains_key(&id)) {
                a.cancel.cancel();
                return false;
            }
            true
        });
    }
    pub(super) fn publish(
        &mut self,
        id: ConnectionId,
        c: Connection,
        attempt: Option<AttemptId>,
        first: u64,
    ) {
        let mut capacity = c
            .capacity
            .min(self.limits.map_or(0, |l| l.streams_per_connection));
        if let Some(a) = attempt
            && let Some(p) = self.pending.remove(&a)
        {
            p.done.cancel();
            if p.callback_wait {
                p.cancel.cancel();
                if let Some(binding) = self.sources.get_mut(&p.source) {
                    binding.stats.elapsed = p.started.elapsed();
                    binding.cooldowns.retain(|route, _| route.path != p.path);
                }
            } else if p.connection != id {
                p.cancel.cancel();
                self.draining.insert(a, p);
            }
        }
        let mut ids: Vec<_> = self
            .streams
            .values()
            .filter(|u| u.id == first || attempt.is_some() && u.attempt == attempt)
            .map(|u| u.id)
            .collect();
        ids.sort_by_key(|&x| (x != first, x));
        for key in ids {
            if let Some(u) = self.streams.get_mut(&key) {
                u.attempt = None;
                if capacity > 0 && !u.cancel.is_cancelled() {
                    u.connection = Some(id);
                    self.activity.task(u.source.task);
                    u.error = None;
                    capacity -= 1;
                }
            }
        }
        if let Some(b) = self.sources.get_mut(&c.source) {
            b.stats.successes = b.stats.successes.saturating_add(1);
            b.stats.last_success = Some(c.path);
        }
        self.live.insert(id, c);
        self.reap();
    }
    pub(super) fn trim(&mut self, l: Limits) {
        self.trim_server(l);
        // 已撤销的 Server 与 draining 中的任务拨号一样，实际收回前仍计入新准入，
        // 计算需要额外撤销多少尝试时排除它，避免无谓地中断其他协议。
        let cancelled = usize::from(
            self.server_link
                .as_ref()
                .is_some_and(|a| a.cancel.is_cancelled()),
        );
        let server_dialing = self.server_dialing().saturating_sub(cancelled);
        let mut ids: Vec<_> = self.pending.keys().copied().collect();
        ids.sort_by_key(|id| id.0);
        while let Some(id) = ids.pop() {
            let dialing = self
                .pending
                .values()
                .filter(|p| p.address.is_some())
                .count();
            if self.total() - self.draining.len() - cancelled <= l.connections
                && dialing + server_dialing <= l.dialing
                && self.pending.len() - dialing <= l.negotiations
                && l.streams_per_connection > 0
            {
                break;
            }
            self.cancel_where(|u| u.attempt == Some(id));
        }
    }
}

#[cfg(test)]
mod pressure_tests {
    use super::*;
    #[tokio::test(start_paused = true)]
    async fn pressure_uses_idle_time_availability_and_previous_delivery() {
        let s = PeerStatus::default();
        let ready = || s.reclaimable(Instant::now()).is_some();
        s.established(Instant::now());
        tokio::time::advance(Duration::from_secs(10)).await;
        assert!(ready());
        s.interest(true);
        tokio::time::advance(Duration::from_secs(59)).await;
        s.idle(true);
        assert!(!ready());
        tokio::time::advance(Duration::from_secs(1)).await;
        assert!(ready());
        s.running(PeerOperation::Download);
        tokio::time::advance(Duration::from_secs(150)).await;
        assert!(!ready());
        s.delivered();
        s.idle(false);
        tokio::time::advance(Duration::from_secs(40)).await;
        s.idle(true);
        tokio::time::advance(Duration::from_secs(119)).await;
        assert!(!ready());
        s.idle(true);
        tokio::time::advance(Duration::from_secs(1)).await;
        assert!(ready());
        s.disconnect();
        assert!(!ready());
        s.established(Instant::now());
        s.interest(true);
        tokio::time::advance(Duration::from_secs(60)).await;
        assert!(ready());
    }
}
