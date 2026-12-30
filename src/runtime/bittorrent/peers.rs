//! 地址入队和结果归档由调度器串行处理，网络和分块操作由每个地址独立执行。
mod schedule;
use super::{BtConfig, BtUtp};
use crate::{
    EngineHandle, TaskId,
    bt::{
        BtError, Config, Metadata, Peer, UtpEndpoint, bt_log,
        discovery::{Activity, Live},
        resume::{PeerId as Key, PeerPool, PeerRuntime},
        tracker::Plan,
    },
    network::{Failure, Limits, NetworkError},
};
use schedule::{Entry, Priority, Schedule};
use std::{collections::HashMap, io::ErrorKind, sync::Arc, time::Duration};
use tokio::task::JoinSet;
use tokio::time::Instant;

type Outcome = Result<Option<Metadata>, BtError>;

async fn attempt(
    peer: &Peer,
    resolving: bool,
    endpoint: Option<&UtpEndpoint>,
    config: Config,
    deadline: Instant,
) -> Outcome {
    match (resolving, endpoint) {
        (true, None) => peer.fetch(config, deadline).await.map(Some),
        (true, Some(ep)) => peer.fetch_utp(ep, config, deadline).await.map(Some),
        (false, None) => peer.connect(config, deadline).await.map(|()| None),
        (false, Some(ep)) => peer.connect_utp(ep, config, deadline).await.map(|()| None),
    }
}

#[derive(Clone)]
pub(super) enum Transport {
    Tcp,
    Utp(UtpEndpoint),
    TcpFirst(Arc<BtUtp>, Arc<EngineHandle>),
}

// 本地限流、容量不足、身份错误和协议拒绝均不能触发打洞。
fn connection_failed(result: &Outcome) -> bool {
    matches!(
        result,
        Err(BtError::Network(NetworkError::Failed(
            Failure::Refused | Failure::Timeout | Failure::Unreachable
        )))
    )
}

impl Transport {
    async fn run(
        &self,
        peer: &Peer,
        invited: bool,
        resolving: bool,
        config: Config,
        deadline: Instant,
        epoch: u64,
    ) -> Outcome {
        // 调度后邀请可能失效。凭邀请提前出队的地址绝不能改走仍在冷却的直连。
        if invited && (resolving || matches!(self, Self::Tcp) || !peer.invited()) {
            return Err(BtError::Cancelled);
        }
        let ep = match self {
            Self::Tcp => return attempt(peer, resolving, None, config, deadline).await,
            Self::Utp(ep) => ep.clone(),
            Self::TcpFirst(port, h) => {
                let v6 = peer.address().is_ipv6();
                if !invited {
                    let result = attempt(peer, resolving, None, config, deadline).await;
                    if !connection_failed(&result)
                        || Instant::now() >= deadline
                        || h.network().epoch() != epoch
                    {
                        return result;
                    }
                    match port.endpoint_for(h, v6).await {
                        Ok(ep) => ep,
                        Err(BtError::Io(kind)) => {
                            // 本机 UDP 不可用时保留已经发生的 TCP 结果，只结算一次。
                            bt_log!("peer.route stage=bind path=Utp ipv6={v6} reason={kind:?}");
                            return result;
                        }
                        Err(e) => return Err(e),
                    }
                } else {
                    let ep = port.endpoint_for(h, v6).await?;
                    if !port.accepts(&ep) {
                        return Err(BtError::Cancelled);
                    }
                    ep
                }
            }
        };
        // C 已收到一次性邀请，直接从共享 UDP 端口建连，避免浪费会合窗口。
        if invited {
            return peer.punch(&ep, config, deadline, None).await.map(|()| None);
        }
        let result = attempt(peer, resolving, Some(&ep), config, deadline).await;
        if !resolving
            && connection_failed(&result)
            && let Some(reply) = peer.rendezvous(deadline).await
        {
            return peer
                .punch(&ep, config, deadline, Some(&reply))
                .await
                .map(|()| None);
        }
        result
    }
}

impl PeerPool {
    fn yield_to_tracker(&self, now: Instant, dialing_limit: usize) -> usize {
        usize::from(dialing_limit > 1 && self.tracker_retry_until.is_some_and(|until| now < until))
    }
}

impl PeerRuntime {
    /// 同一轮 TCP、µTP 和协议回退只在最终失败处结算一次。
    fn finish(&self, now: Instant, result: &Outcome, connected: bool, coordinated: bool) {
        let mut t = self.timing.lock().unwrap();
        let cooling = t.next(false).is_some_and(|at| at > now);
        if coordinated && let Some(at) = t.next(false) {
            t.defer(at);
        }
        Self::settle(&mut t, now, result, connected);
        if !cooling && !connected && !coordinated && connection_failed(result) {
            t.allow_invitation();
        }
    }

    fn settle(
        t: &mut crate::bt::adaptive::PeerTiming,
        now: Instant,
        result: &Outcome,
        connected: bool,
    ) {
        let seconds = match result {
            Ok(Some(_)) => return,
            Err(
                BtError::Timeout
                | BtError::Io(ErrorKind::TimedOut)
                | BtError::Network(NetworkError::Failed(Failure::Timeout)),
            ) => {
                // 保活会话已就地处理过的超时不因取消帧写入失败重复累计。
                if t.next(false).is_none_or(|at| at <= now) {
                    t.timeout(now, !connected);
                }
                return;
            }
            Err(BtError::Network(NetworkError::RetryAt(at))) => {
                t.defer((*at).max(now + Duration::from_millis(200)));
                return;
            }
            Err(BtError::MetadataSize) => 600,
            Err(
                BtError::Network(NetworkError::Failed(Failure::Content | Failure::Credentials))
                | BtError::Handshake
                | BtError::Proof
                | BtError::HashConflict(_)
                | BtError::Identity
                | BtError::Wire
                | BtError::Encryption,
            ) => 300,
            Err(BtError::Integrity(_)) => {
                if t.next(false).is_none_or(|at| at <= now) {
                    t.defer(
                        now + Duration::from_secs(
                            60 + u64::from(getrandom::u32().unwrap_or_default() % 121),
                        ),
                    );
                }
                return;
            }
            // 本地策略限制和正常收尾不增加远端异常延迟。
            Err(BtError::Network(NetworkError::Policy)) => {
                t.defer(now + Duration::from_secs(30));
                return;
            }
            Ok(None) => {
                t.defer(now + Duration::from_secs(10));
                return;
            }
            Err(
                BtError::Network(NetworkError::Failed(Failure::Refused | Failure::Unreachable))
                | BtError::Io(ErrorKind::ConnectionRefused),
            ) => 30,
            Err(BtError::MetadataRejected | BtError::HandshakeInterrupted | BtError::Io(_)) => 10,
            _ => {
                t.defer(now + Duration::from_millis(500));
                return;
            }
        };
        t.error(now, !connected, seconds);
    }
}

/// 当前活动阶段的候选授权和有序队列。每个地址只占一个队列位置或一个连接。
pub(super) struct Peers<'a> {
    plan: &'a Plan,
    task: TaskId,
    limits: &'a Limits,
    epoch: u64,
    transport: Transport,
    resolving: bool,
    sessions: HashMap<Key, Arc<Activity>>,
    candidates: HashMap<Key, Peer>,
    scheduled: Schedule,
    pub(super) metadata: Option<Arc<crate::bt::MetadataPool>>,
    pub(super) handoff: Vec<Box<crate::bt::Handoff>>,
    slots: &'a Arc<tokio::sync::Semaphore>,
    pending: JoinSet<(Entry, Outcome)>,
}

impl<'a> Peers<'a> {
    pub fn new(
        task: TaskId,
        limits: &'a Limits,
        epoch: u64,
        transport: Transport,
        resolving: bool,
        plan: &'a Plan,
        slots: &'a Arc<tokio::sync::Semaphore>,
    ) -> Self {
        Self {
            plan,
            task,
            limits,
            epoch,
            transport,
            resolving,
            sessions: HashMap::new(),
            scheduled: Default::default(),
            candidates: Default::default(),
            metadata: resolving.then(|| Arc::new(crate::bt::MetadataPool::new(plan.peers.clone()))),
            handoff: vec![],
            slots,
            pending: JoinSet::new(),
        }
    }

    pub fn activate(&self) {
        // 仍在传输的连接也需要向对端发布已校验的新片。唤醒不会打断在途请求。
        for peer in self.sessions.values() {
            if peer.state.connected() {
                peer.wakeup.notify_one();
            }
        }
    }
    pub async fn collect(&mut self, m: &mut Metadata) {
        if let Some(pool) = &self.metadata {
            pool.ready(m.piece_count());
            let _ = tokio::time::timeout(Duration::from_millis(50), async {
                while self.pending.join_next().await.is_some() {}
            })
            .await;
            m.handoff.extend(pool.drain());
        }
    }
    pub async fn shutdown(&mut self) {
        self.pending.shutdown().await;
    }
    pub fn is_empty(&self) -> bool {
        self.pending.is_empty()
    }
    /// 仅在发现源变化时合并快照。拨号前仍由 Peer 独立核验授权。
    pub fn refresh(&mut self, live: &mut Live<'_>, bound: &super::Bound, scoped: bool) {
        let now = Instant::now();
        let limit = self.limits.sources;
        let candidates = if scoped {
            live.take_updates(self.epoch, limit)
        } else {
            live.peers(self.epoch, limit)
        };
        let mut received = 0;
        let mut pool = self.plan.peers.lock().unwrap();
        let mut changed = false;
        let mut fresh = std::collections::HashSet::new();
        self.candidates.retain(|_, p| scoped && p.current());
        for peer in candidates {
            let pex = peer.task_pex();
            if pex {
                received += 1;
            }
            let addr = peer.address();
            let key = if let Some(p) = pool.find(addr) {
                p.id
            } else {
                let Some((id, old)) = pool.admit(addr, limit, |id| self.sessions.contains_key(&id))
                else {
                    continue;
                };
                if let Some(old) = old {
                    self.candidates.remove(&old);
                    if let super::Bound::Files(t) = bound {
                        t.forget_peer(old);
                    }
                }
                changed = true;
                if pex {
                    fresh.insert(id);
                }
                id
            };
            if let Some(prev) = self.candidates.get_mut(&key) {
                if !pex || !prev.task_pex() {
                    prev.merge_sources(peer);
                }
            } else {
                self.candidates.insert(key, peer);
            }
        }
        if changed {
            self.plan.changed();
        }
        if received > 0 {
            crate::diagnostics::bt(
                self.task,
                "pex_pool",
                false,
                format_args!(
                    "received={received} new={} size={}",
                    fresh.len(),
                    pool.peers.len()
                ),
            );
        }
        self.scheduled
            .refresh(self.candidates.iter().filter_map(|(&key, peer)| {
                if self.sessions.contains_key(&key) {
                    return None;
                }

                let priority = Priority::from_invitation(peer.invited());
                let at = pool
                    .get(key)?
                    .timing
                    .lock()
                    .unwrap()
                    .next(priority == Priority::Invited)
                    .unwrap_or(now);
                let new_pex = fresh.contains(&key);
                let at = if (new_pex || Some(key) == pool.preferred) && at <= now {
                    now.checked_sub(Duration::from_secs(1)).unwrap_or(now)
                } else {
                    at
                };
                Some(Entry {
                    at,
                    key,
                    priority,
                    ipv6: peer.address().is_ipv6(),
                    new_pex,
                })
            }));
    }

    /// 等待期间引荐可能已撤回，或协调窗口已经过期。旧提示失效时保留其他来源的授权。
    fn next_candidate(&mut self, now: Instant) -> Option<Entry> {
        loop {
            let entry = self.scheduled.first(now)?;
            if entry.at > now {
                return Some(entry);
            }
            let Some(peer) = self.candidates.get(&entry.key) else {
                self.scheduled.discard(entry);
                continue;
            };
            if self.sessions.contains_key(&entry.key) || !peer.current() {
                self.scheduled.discard(entry);
                continue;
            }
            let invited = peer.invited();
            let next = self
                .plan
                .peers
                .lock()
                .unwrap()
                .get(entry.key)
                .and_then(|p| p.timing.lock().unwrap().next(invited));
            if let Some(at) = next.max(peer.piece_delay(invited)).filter(|at| *at > now) {
                self.scheduled.discard(entry);
                self.scheduled.insert(Entry { at, ..entry });
                continue;
            }
            let priority = Priority::from_invitation(invited);
            if priority != entry.priority {
                self.scheduled.discard(entry);
                self.scheduled.insert(Entry { priority, ..entry });
                continue;
            }
            return Some(entry);
        }
    }

    pub fn fill(&mut self, config: &BtConfig, h: &EngineHandle) -> Option<Instant> {
        let mut limit = self
            .limits
            .per_task
            .min(self.limits.connections)
            .min(crate::network::BT_PEERS);
        if self.resolving {
            // 握手后按任务共享元数据分块，每条连接只领取一块。
            limit = limit.min(self.limits.dialing);
        }
        let now = Instant::now();
        // 候选在等待期间可能已过授权期限。没有可拨地址时不要挤掉暂停连接。
        let first = self.next_candidate(now)?;
        if first.at > now {
            return Some(first.at);
        }
        // 这里只裁剪本轮待调度数。真正的地址、连接和速率准入仍由共享网络层原子检查。
        let network = h.network();
        if network.task_scoped() {
            if let Some(at) = network.task_dial_retry(self.task) {
                return Some(at);
            }
            let room = network.peer_room(self.task, limit, self.pending.len());
            if self.pending.len() >= room {
                network.yield_idle(self.task, limit);
                return Some(now + Duration::from_secs(1));
            }
            limit = room;
        } else {
            if self.pending.len() >= limit {
                if let Some(at) = network.dial_retry() {
                    return Some(at);
                }
                network.yield_idle(self.task, limit);
                return Some(now + Duration::from_secs(1));
            }
            let usage = network.usage();
            let free = self
                .limits
                .dialing
                .saturating_sub(usage.dialing)
                .min(self.limits.connections.saturating_sub(usage.occupied));
            if free == 0 {
                network.bt_dial_room(self.task, self.epoch, 0);
                // 达到物理连接上限时，普通拨号尚未进入准入层。只为真正到期的候选让位。
                if usage.occupied >= self.limits.connections && usage.dialing < self.limits.dialing
                {
                    network.make_room();
                }
                return Some(now + Duration::from_millis(250));
            }
            if let Some(at) = network.dial_retry() {
                return Some(at);
            }
            // Tracker、DHT 和其他任务也在争用全局额度。等待 B 或正在申请协调拨号
            // 的候选还没有进入 usage.dialing，不能给本任务的普通直连重复分配这份余量。
            // 只限制本轮新增数，实际拨号仍需重新准入。驱动启动后由网络层计数。
            let free = free.saturating_sub(network.pending_introductions(self.task, self.epoch));
            let free = free.saturating_sub(
                self.plan
                    .peers
                    .lock()
                    .unwrap()
                    .yield_to_tracker(now, self.limits.dialing),
            );
            let free = network.bt_dial_room(self.task, self.epoch, free);
            // 状态通知可能先于新建 Future 的第一次轮询，不能重复消费尚未反映到 usage 的空位。
            limit = limit
                .min(self.pending.len().saturating_add(free))
                .min(usage.connected.saturating_add(self.limits.dialing));
            if self.pending.len() >= limit {
                return Some(now + Duration::from_millis(250));
            }
        }
        while let Some(entry) = self.next_candidate(now) {
            if entry.at > now {
                return Some(entry.at);
            }
            if self.pending.len() >= limit {
                return Some(now + Duration::from_millis(250));
            }
            // 每个任务独立持有额度。无额度时只停止新拨号，已有会话由 Tokio 独立推进。
            let Ok(permit) = self.slots.clone().try_acquire_owned() else {
                return Some(now + Duration::from_millis(250));
            };
            self.scheduled.dispatch(entry, now);
            let k = entry.key;
            let invited = entry.priority == Priority::Invited;
            let Some(runtime) = self.plan.peers.lock().unwrap().get(k).cloned() else {
                continue;
            };
            let Some(mut peer) = self.candidates.get(&k).cloned() else {
                continue;
            };
            if entry.new_pex {
                crate::diagnostics::bt(self.task, "pex_dial", false, format_args!("peer={k:016x}"));
            }
            let activity = Arc::new(Activity::new(runtime, self.metadata.clone()));
            self.sessions.insert(k, Arc::clone(&activity));
            peer.activity = Some(activity);
            let connection = config.connection;
            let transport = self.transport.clone();
            let deadline = now + config.session_timeout;
            let resolving = self.resolving;
            let epoch = self.epoch;
            // 先登记地址再派发，重复发现不会创建第二个执行者。JoinSet 随任务退出取消子任务。
            let handoff = self
                .handoff
                .iter()
                .position(|w| !invited && w.address == peer.address() && w.expires > Instant::now())
                .map(|i| self.handoff.swap_remove(i));
            self.pending.spawn(async move {
                let _permit = permit;
                let activity = peer.activity.as_ref().expect("registered peer");
                activity.state.connecting();
                let result = if let Some(wire) = handoff {
                    peer.resume_tcp(wire, connection, deadline)
                        .await
                        .map(|()| None)
                } else {
                    transport
                        .run(&peer, invited, resolving, connection, deadline, epoch)
                        .await
                };
                let coordinated = invited
                    || activity
                        .coordinated
                        .load(std::sync::atomic::Ordering::Relaxed);
                activity.peer.finish(
                    Instant::now(),
                    &result,
                    activity.state.connected(),
                    coordinated,
                );
                activity.state.disconnect();
                (entry, result)
            });
        }
        None
    }

    pub async fn finished(&mut self, paused: bool) -> Outcome {
        if self.pending.is_empty() {
            return std::future::pending().await;
        }
        let (entry, result) = match self.pending.join_next().await.expect("active peer") {
            Ok(done) => done,
            Err(e) if e.is_panic() => std::panic::resume_unwind(e.into_panic()),
            Err(_) => return Err(BtError::Cancelled),
        };
        let key = entry.key;
        let Some(activity) = self.sessions.remove(&key) else {
            return Ok(None);
        };
        if paused {
            return result;
        }
        let now = Instant::now();
        if matches!(result, Ok(Some(_))) {
            self.plan.peers.lock().unwrap().preferred = Some(key);
        }
        let timing = *activity.peer.timing.lock().unwrap();
        let until = timing.next(false).unwrap_or(now);
        if result.is_err()
            && !matches!(
                result,
                Err(BtError::Cancelled
                    | BtError::Network(NetworkError::Capacity | NetworkError::RetryAt(_)))
            )
        {
            crate::diagnostics::bt(
                self.task,
                "peer_retry",
                false,
                format_args!(
                    "peer={key:016x} metadata={} timeouts={:?} wait_ms={} reason={:?}",
                    self.resolving,
                    timing.counts(),
                    until.saturating_duration_since(now).as_millis(),
                    result.as_ref().err()
                ),
            );
            bt_log!(
                "peer.retry task={} timeouts={:?} wait_ms={}",
                self.task.1,
                timing.counts(),
                until.saturating_duration_since(now).as_millis()
            );
        }
        if let Some(peer) = self.candidates.get(&key).filter(|p| p.current()) {
            let priority = Priority::from_invitation(peer.invited());
            self.scheduled.insert(Entry {
                at: timing.next(priority == Priority::Invited).unwrap_or(now),
                key,
                priority,
                ipv6: peer.address().is_ipv6(),
                new_pex: false,
            });
        }
        result
    }
}

impl Drop for Peers<'_> {
    fn drop(&mut self) {
        self.pending.abort_all();
        for activity in self.sessions.values() {
            activity.state.disconnect();
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn tracker_gets_one_bounded_retry_window_only_when_waiting() {
        let now = Instant::now();
        let mut pool = PeerPool::default();
        assert_eq!(pool.yield_to_tracker(now, 16), 0);
        let until = now + Duration::from_millis(450);
        pool.tracker_retry_until = Some(until);
        assert_eq!(pool.yield_to_tracker(now, 16), 1);
        assert_eq!(pool.yield_to_tracker(now, 1), 0);
        assert_eq!(pool.yield_to_tracker(until, 16), 0);
    }

    #[test]
    fn connection_and_request_timeouts_are_independent() {
        use crate::bt::adaptive::Operation::*;
        let peer = PeerRuntime::new(1, ([127, 0, 0, 1], 6881).into());
        let mut now = Instant::now();
        for (budget, delay) in [(2, 10), (3, 20), (5, 30), (8, 40), (12, 40)] {
            assert_eq!(
                peer.timing.lock().unwrap().budget(Connect).as_secs(),
                budget
            );
            peer.finish(
                now,
                &Err(BtError::Network(NetworkError::Failed(Failure::Timeout))),
                false,
                false,
            );
            now += Duration::from_secs(delay);
            assert_eq!(peer.next(), Some(now));
        }
        assert_eq!(peer.timing.lock().unwrap().budget(Block).as_secs(), 6);
        peer.timing.lock().unwrap().connected();
        for (budget, delay) in [(6, 10), (10, 20), (15, 30), (30, 40), (60, 40)] {
            let t = *peer.timing.lock().unwrap();
            assert_eq!(t.budget(Connect).as_secs(), 2);
            assert_eq!(t.budget(Block).as_secs(), budget);
            peer.finish(now, &Err(BtError::Timeout), true, false);
            now += Duration::from_secs(delay);
            assert_eq!(peer.next(), Some(now));
            peer.timing.lock().unwrap().connected();
        }
        let mut t = peer.timing.lock().unwrap();
        t.success(Duration::from_secs(2));
        assert_eq!(t.counts(), [0, 0]);
        assert_eq!(t.budget(Block).as_secs(), 7);
        t.timeout(now, true);
        assert_eq!(t.budget(Block).as_secs(), 7);
        t.success(Duration::from_secs(1));
        assert_eq!(t.counts(), [1, 0]);
    }

    #[test]
    fn refusal_validation_and_local_pressure_do_not_increment_timeouts() {
        let peer = PeerRuntime::new(1, ([127, 0, 0, 1], 6881).into());
        let now = Instant::now();
        for (reason, delay) in [
            (BtError::MetadataRejected, 10),
            (BtError::Network(NetworkError::Failed(Failure::Refused)), 30),
            (BtError::Identity, 300),
            (BtError::MetadataSize, 600),
        ] {
            peer.finish(now, &Err(reason), false, false);
            assert_eq!(peer.next(), Some(now + Duration::from_secs(delay)));
        }
        for reason in [
            BtError::Cancelled,
            BtError::Network(NetworkError::Capacity),
            BtError::Network(NetworkError::RetryAt(now + Duration::from_secs(10))),
        ] {
            peer.finish(now, &Err(reason), false, false);
            assert_eq!(peer.next(), Some(now + Duration::from_secs(600)));
        }
        assert_eq!(peer.timing.lock().unwrap().counts(), [0, 0]);
    }

    #[test]
    fn invitation_can_only_bypass_a_direct_dial_failure_once() {
        let peer = PeerRuntime::new(1, ([127, 0, 0, 1], 6881).into());
        let now = Instant::now();
        let failure = Err(BtError::Network(NetworkError::Failed(Failure::Timeout)));
        peer.finish(now, &failure, false, false);
        assert_eq!(peer.timing.lock().unwrap().next(true), None);
        let until = peer.next();
        peer.finish(now, &Err(BtError::Cancelled), false, true);
        assert_eq!(peer.timing.lock().unwrap().next(true), until);
        peer.finish(now, &Err(BtError::Wire), false, false);
        assert_eq!(
            peer.timing.lock().unwrap().next(true),
            Some(now + Duration::from_secs(300))
        );
    }

    #[test]
    fn peer_exceptions_escalate_per_phase_and_reset_only_on_matching_success() {
        let peer = PeerRuntime::new(1, ([127, 0, 0, 1], 6881).into());
        let mut now = Instant::now();
        let mut step = |connected, reason, seconds| {
            peer.finish(now, &Err(reason), connected, false);
            now += Duration::from_secs(seconds);
            assert_eq!(peer.next(), Some(now));
        };
        for delay in [10, 20, 30] {
            step(false, BtError::Io(ErrorKind::ConnectionReset), delay);
        }
        step(
            false,
            BtError::Network(NetworkError::Failed(Failure::Unreachable)),
            40,
        );
        peer.timing.lock().unwrap().connected();
        step(true, BtError::MetadataRejected, 10);
        peer.timing.lock().unwrap().connected();
        step(true, BtError::MetadataRejected, 20);
        step(false, BtError::Io(ErrorKind::ConnectionRefused), 30);
        peer.timing.lock().unwrap().success(Duration::from_secs(1));
        step(true, BtError::MetadataRejected, 10);
        step(false, BtError::Io(ErrorKind::ConnectionReset), 40);
        step(false, BtError::Handshake, 300);
        for n in 1..=40 {
            step(false, BtError::Handshake, (300 + n * 10).min(600));
        }
        assert_eq!(peer.timing.lock().unwrap().counts(), [0, 0]);
    }
}
