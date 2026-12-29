//! 地址入队和结果归档由调度器串行处理，网络和分块操作由每个地址独立执行。
mod schedule;
use super::{BtConfig, BtUtp};
use crate::{
    EngineHandle, TaskId,
    backoff::{BT_TRANSPORT, BT_VALIDATION, metadata_size_delay},
    bt::{
        BtError, Config, Metadata, Peer, UtpEndpoint, bt_log,
        discovery::{Activity, Live},
        resume::{PeerKey as Key, PeerPool, Retry, wall_ms},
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

    /// 暂停回收连接时不新增处罚。已交付整片的连接仍应清除此前的失败记录。
    fn finish_paused(&mut self, key: Key, activity: &Activity) {
        if activity.verified.load(std::sync::atomic::Ordering::Relaxed)
            && let Some(retry) = self.retry.get_mut(&key)
        {
            retry.delivered();
        }
    }

    /// 发现来源可能在连接结束前轮换。历史已满时只能替换离开候选的地址，
    /// 如果所有位置都属于当前候选，迟到的旧结果不能突破上限或挤掉它们的退避。
    fn retry_for(
        &mut self,
        key: Key,
        limit: usize,
        current: impl Fn(&Key) -> bool,
    ) -> Option<&mut Retry> {
        if self.retry.len() >= limit && !self.retry.contains_key(&key) {
            let old = self
                .retry
                .iter()
                .filter(|(k, _)| !current(k))
                .min_by_key(|(_, r)| r.until)
                .map(|(k, _)| *k)?;
            self.retry.remove(&old);
        }
        Some(self.retry.entry(key).or_default())
    }
}

impl Retry {
    /// 有效交付清除两类惩罚，允许下次正常调度。
    fn delivered(&mut self) {
        self.failures = [0; 2];
        self.timing.next_at_ms = None;
        self.until = None;
        self.direct_backoff = false;
    }

    fn ready_at(self, priority: Priority, now: Instant) -> Instant {
        if self.direct_backoff && priority == Priority::Invited {
            return now;
        }
        self.until.unwrap_or(now)
    }

    fn record(
        &mut self,
        now: Instant,
        result: &Outcome,
        activity: &Activity,
        dispatched: Priority,
    ) -> Instant {
        // 同一轮 TCP、µTP 和协议回退只在最终失败处结算一次。
        let mut timing = activity.timeout.lock().unwrap();
        if matches!(
            result,
            Err(BtError::Timeout
                | BtError::Io(ErrorKind::TimedOut)
                | BtError::Network(NetworkError::Failed(Failure::Timeout)))
        ) {
            timing.timed_out();
        }
        self.timeout = *timing;
        drop(timing);
        use std::sync::atomic::Ordering::Relaxed;
        let connected = activity.state.connected();
        // 主动打洞可能始于普通拨号，受邀方则可能在调用 punch 之前就因过期退出。
        let coordinated = dispatched == Priority::Invited || activity.coordinated.load(Relaxed);
        self.direct_backoff = !connected && !coordinated && connection_failed(result);
        let prior = self.until;
        let mut until = self.settle(now, result, activity.verified.load(Relaxed));
        // 邀请被撤销、容量不足或协调失败，均不能缩短普通直连的原退避。
        if coordinated && !connected {
            until = until.max(prior.unwrap_or(now));
        }
        self.until = Some(until);
        until
    }

    /// 本地排队及暂停均不累计远端失败。网络层的 RetryAt 是最早重试下界。
    fn settle(&mut self, now: Instant, result: &Outcome, progress: bool) -> Instant {
        // 仅握手成功无法证明对端能交付数据，否则连续下载超时每次都只会等 10 秒。
        if progress || matches!(result, Ok(Some(_))) {
            self.delivered();
        }
        let delay = match result {
            Ok(Some(_)) => return now,
            // 拒绝本次传输只让出调度机会，不增加校验失败次数。
            Ok(None) | Err(BtError::MetadataRejected) => return now + BT_TRANSPORT.step,
            Err(BtError::Network(NetworkError::RetryAt(at))) => {
                return (*at).max(now + Duration::from_millis(200));
            }
            // 本机策略可能动态变化。短暂冷却避免持续重复尝试 TCP，但不惩罚对端。
            Err(BtError::Network(NetworkError::Policy)) => return now + Duration::from_secs(30),
            _ if connection_failed(result) => BT_TRANSPORT.failed(&mut self.failures[0]),
            Err(
                BtError::Timeout
                | BtError::HandshakeInterrupted
                | BtError::Encryption
                | BtError::Io(
                    ErrorKind::ConnectionRefused
                    | ErrorKind::ConnectionReset
                    | ErrorKind::ConnectionAborted
                    | ErrorKind::NotConnected
                    | ErrorKind::HostUnreachable
                    | ErrorKind::NetworkUnreachable
                    | ErrorKind::NetworkDown
                    | ErrorKind::UnexpectedEof
                    | ErrorKind::BrokenPipe
                    | ErrorKind::WriteZero
                    | ErrorKind::TimedOut,
                ),
            ) => BT_TRANSPORT.failed(&mut self.failures[0]),
            Err(BtError::MetadataSize) => {
                self.failures[1] = self.failures[1].saturating_add(1);
                metadata_size_delay(self.failures[1])
            }
            // 同一种身份拒绝在入站和出站的返回值不同，统一使用协议错误退避。
            Err(
                BtError::Network(NetworkError::Failed(Failure::Content | Failure::Credentials))
                | BtError::Handshake
                | BtError::Integrity(_)
                | BtError::Proof
                | BtError::HashConflict(_)
                | BtError::Identity
                | BtError::Wire,
            ) => BT_VALIDATION.failed(&mut self.failures[1]),
            _ => return now + Duration::from_millis(500),
        };
        self.timing.next_at_ms = Some(wall_ms().saturating_add(delay.as_millis() as u64));
        now + delay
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
    pending: JoinSet<(Entry, Outcome, Retry)>,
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
        // 阶段切换时尚未经过 finished 的连接（包括可复用的连接）也要保留最新样本。
        let mut peers = self.plan.peers.lock().unwrap();
        for (key, a) in &self.sessions {
            if let Some(saved) = peers.retry.get_mut(key) {
                saved.timeout = *a.timeout.lock().unwrap();
            }
        }
    }
    pub fn is_empty(&self) -> bool {
        self.pending.is_empty()
    }
    /// 仅在发现源变化时合并快照。拨号前仍由 Peer 独立核验授权。
    pub fn refresh(&mut self, live: &Live<'_>) {
        let now = Instant::now();
        let candidates = live.peers(self.epoch, self.limits.sources);
        self.candidates = candidates.into_iter().map(|p| (key(&p), p)).collect();
        // 首次发现前候选可能为空，保留此前的历史。只有本次重新发现的地址可以入队。
        let mut pool = self.plan.peers.lock().unwrap();
        for &key in self.candidates.keys() {
            pool.retry_for(key, self.limits.sources, |k| {
                self.candidates.contains_key(k)
            });
        }
        self.plan.changed();
        self.scheduled
            .refresh(self.candidates.iter().filter_map(|(&key, peer)| {
                if self.sessions.contains_key(&key) {
                    return None;
                }
                let retry = pool.retry.get(&key).copied().unwrap_or_default();
                let priority = Priority::from_invitation(peer.invited());
                let at = retry.ready_at(priority, now);
                let at = if Some(key) == pool.preferred && at <= now {
                    now.checked_sub(Duration::from_secs(1)).unwrap_or(now)
                } else {
                    at
                };
                Some(Entry { at, key, priority })
            }));
    }

    /// 等待期间引荐可能已撤回，或协调窗口已经过期。旧提示失效时保留其他来源的授权。
    fn next_candidate(&mut self, now: Instant) -> Option<Entry> {
        loop {
            let entry = self.scheduled.first(now)?;
            if entry.at > now {
                return Some(entry);
            }
            let peer = &self.candidates[&entry.key];
            if self.sessions.contains_key(&entry.key) || !peer.current() {
                self.scheduled.discard(entry);
                continue;
            }
            if let Some(at) = peer.piece_delay() {
                self.scheduled.discard(entry);
                self.scheduled.insert(Entry { at, ..entry });
                continue;
            }
            if entry.priority != Priority::Ordinary {
                let retry = self
                    .plan
                    .peers
                    .lock()
                    .unwrap()
                    .retry
                    .get(&entry.key)
                    .copied()
                    .unwrap_or_default();
                let priority = Priority::from_invitation(peer.invited());
                if priority != entry.priority {
                    self.scheduled.discard(entry);
                    // 过期的邀请可能仍有 Tracker/PEX 直连授权，必须恢复直连截止时间。
                    self.scheduled.insert(Entry {
                        at: retry.ready_at(priority, entry.at),
                        priority,
                        ..entry
                    });
                    continue;
                }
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
            let mut pool = self.plan.peers.lock().unwrap();
            let retry = pool.retry.get_mut(&k).expect("当前候选保留重试记录");
            retry.timing.last_attempt_at_ms = Some(wall_ms());
            self.plan.changed();
            if invited {
                // 在提交时消费提前调度机会。随后即使任务暂停，也不能让第二份邀请重复提权。
                retry.direct_backoff = false;
            }
            let mut activity = Activity::default();
            activity.metadata = self.metadata.clone();
            *activity.timeout.get_mut().unwrap() = retry.timeout;
            let activity = Arc::new(activity);
            let mut retry = *retry;
            drop(pool);
            let mut peer = self.candidates[&k].clone();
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
                .position(|w| !invited && w.address == k && w.expires > Instant::now())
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
                let now = Instant::now();
                if matches!(result, Err(BtError::Integrity(_)))
                    && let Some(at) = peer.piece_delay()
                {
                    retry.until = Some(at.max(retry.until.unwrap_or(now)));
                } else {
                    retry.record(now, &result, activity, entry.priority);
                }
                activity.state.disconnect();
                (entry, result, retry)
            });
        }
        None
    }

    pub async fn finished(&mut self, paused: bool) -> Outcome {
        if self.pending.is_empty() {
            return std::future::pending().await;
        }
        let (entry, result, mut retry) = match self.pending.join_next().await.expect("active peer")
        {
            Ok(done) => done,
            Err(e) if e.is_panic() => std::panic::resume_unwind(e.into_panic()),
            Err(_) => return Err(BtError::Cancelled),
        };
        let key = entry.key;
        let activity = self.sessions.remove(&key).expect("active peer");
        let mut pool = self.plan.peers.lock().unwrap();
        self.plan.changed();
        // 暂停本身不算失败。但在等待 B 答复时，直连已明确失败，继续后仍要保留其退避。
        if paused && !connection_failed(&result) {
            pool.finish_paused(key, &activity);
            return result;
        }
        let now = Instant::now();
        if matches!(result, Ok(Some(_))) {
            pool.preferred = Some(key);
        }
        // 容量不足只推迟本地址，任务级限额和拨号速率由准入层统一判断。
        if let Some(saved) = pool.retry_for(key, self.limits.sources, |k| {
            self.candidates.contains_key(k)
        }) {
            if self.resolving
                && saved
                    .until
                    .is_some_and(|at| at > now && at > retry.until.unwrap_or(now))
            {
                retry.until = saved.until;
                retry.timing.next_at_ms = saved.timing.next_at_ms;
                retry.direct_backoff = false;
            }
            *saved = retry;
        } else {
            return result;
        }
        drop(pool);
        let until = retry.until.unwrap_or(now);
        if retry.failures.iter().any(|&n| n > 0) {
            bt_log!(
                "peer.retry task={} failures={:?} wait_ms={}",
                self.task.1,
                retry.failures,
                until.saturating_duration_since(now).as_millis()
            );
        }
        if !paused && let Some(peer) = self.candidates.get(&key).filter(|p| p.current()) {
            let priority = Priority::from_invitation(peer.invited());
            self.scheduled.insert(Entry {
                at: retry.ready_at(priority, now),
                key,
                priority,
            });
        }
        result
    }
}

impl Drop for Peers<'_> {
    fn drop(&mut self) {
        self.pending.abort_all();
        // 退出时取消在途连接，不累计失败。已经校验过的整片仍算一次有效交付。
        if !self.sessions.is_empty() {
            let mut pool = self.plan.peers.lock().unwrap();
            for (key, activity) in &self.sessions {
                let key = *key;
                activity.state.disconnect();
                pool.finish_paused(key, activity);
            }
            self.plan.changed();
        }
    }
}

fn key(peer: &Peer) -> Key {
    peer.address()
}

#[cfg(test)]
mod tests {
    use super::*;

    use std::net::SocketAddr;

    #[test]
    fn missing_metadata_size_doubles_wait_but_a_rejected_block_is_not_a_bad_size() {
        let mut retry = Retry::default();
        let activity = Activity::default();
        let mut now = Instant::now();
        for seconds in [60, 120, 240, 480, 960, 1920, 3840, 7200, 7200] {
            let next = retry.record(
                now,
                &Err(BtError::MetadataSize),
                &activity,
                Priority::Ordinary,
            );
            assert_eq!(next - now, Duration::from_secs(seconds));
            assert_eq!(retry.ready_at(Priority::Ordinary, now), next);
            assert_eq!(retry.ready_at(Priority::Invited, now), next);
            now = next;
        }
        assert_eq!(metadata_size_delay(u8::MAX), Duration::from_secs(7200));
        retry.delivered();
        assert!(retry.timing.next_at_ms.is_none());
        let next = retry.record(
            now,
            &Err(BtError::MetadataRejected),
            &activity,
            Priority::Ordinary,
        );
        assert_eq!(next - now, BT_TRANSPORT.step);
        assert_eq!(retry.failures, [0, 0]);
        assert_eq!(
            retry.settle(next, &Err(BtError::MetadataSize), false) - next,
            Duration::from_secs(60)
        );
    }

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
    fn late_results_respect_the_retry_limit_across_candidate_rotations() {
        let mut pool = PeerPool::default();
        let key = |port| SocketAddr::from(([127, 0, 0, 1], port));
        let stable = key(1);
        let until = Instant::now() + Duration::from_secs(300);
        pool.retry_for(stable, 2, |_| true).unwrap().until = Some(until);
        for port in 3..=10_002 {
            let next = key(port);
            let current = |k: &Key| *k == stable || *k == next;
            let retry = pool.retry_for(next, 2, current).unwrap();
            assert!(retry.until.is_none());
            retry.until = Some(until);
            // 上一轮的连接最后才退出。两个当前地址的冷却都必须保留。
            assert!(pool.retry_for(key(port - 1), 2, current).is_none());
            assert_eq!(pool.retry.len(), 2);
            for k in [stable, next] {
                assert_eq!(pool.retry_for(k, 2, current).unwrap().until, Some(until));
            }
        }
    }

    #[test]
    fn one_invitation_during_direct_backoff_does_not_reopen_either_path_on_failure() {
        let now = Instant::now();
        let mut retry = Retry::default();
        let direct = Activity::default();
        let refused = Err(BtError::Network(NetworkError::Failed(Failure::Refused)));
        let until = retry.record(now, &refused, &direct, Priority::Ordinary);
        assert_eq!(until - now, Duration::from_secs(10));
        let next = now + Duration::from_secs(1);
        assert_eq!(retry.ready_at(Priority::Invited, next), next);
        assert_eq!(retry.ready_at(Priority::Ordinary, next), until);
        // 授权过期或本地队列满时不允许下一轮重放，也不能提前恢复直连。
        for reason in [BtError::Cancelled, BtError::Network(NetworkError::Capacity)] {
            let mut state = retry;
            assert_eq!(
                state.record(next, &Err(reason), &direct, Priority::Invited),
                until
            );
            assert_eq!(state.ready_at(Priority::Invited, next), until);
            assert_eq!(state.ready_at(Priority::Ordinary, next), until);
        }
        // 主动和被动协调都可能在传输层失败。两者都不能触发新的提前邀请。
        for priority in [Priority::Ordinary, Priority::Invited] {
            let mut state = retry;
            let punch = Activity::default();
            punch
                .coordinated
                .store(true, std::sync::atomic::Ordering::Relaxed);
            let next_retry = state.record(next, &refused, &punch, priority);
            assert!(next_retry > until);
            assert_eq!(state.ready_at(Priority::Invited, next), next_retry);
        }
    }

    #[test]
    fn invitation_respects_local_limits_identity_and_session_backoff() {
        let now = Instant::now();
        for error in [
            BtError::Timeout,
            BtError::Handshake,
            BtError::Network(NetworkError::Failed(Failure::Content)),
            BtError::Network(NetworkError::Policy),
            BtError::Network(NetworkError::Capacity),
            BtError::Network(NetworkError::RetryAt(now + Duration::from_secs(60))),
        ] {
            let mut retry = Retry::default();
            let until = retry.record(now, &Err(error), &Activity::default(), Priority::Ordinary);
            assert!(until > now);
            assert_eq!(retry.ready_at(Priority::Invited, now), until);
        }
    }

    #[test]
    fn rendezvous_only_for_dial_failures_and_identity_always_uses_protocol_backoff() {
        let now = Instant::now();
        let mut retry = Retry::default();
        let failure = |e| Err(BtError::Network(NetworkError::Failed(e)));
        for cause in [Failure::Refused, Failure::Unreachable, Failure::Timeout] {
            assert!(connection_failed(&failure(cause)));
        }
        for error in [
            BtError::Network(NetworkError::Policy),
            BtError::Network(NetworkError::Capacity),
            BtError::Network(NetworkError::Stale),
            BtError::Io(ErrorKind::WouldBlock),
        ] {
            let result = Err(error);
            assert!(!connection_failed(&result));
            retry.settle(now, &result, false);
        }
        assert_eq!(retry.failures, [0; 2]);
        for (error, seconds) in [
            (failure(Failure::Content), 60),
            (Err(BtError::Handshake), 120),
            (Err(BtError::Identity), 180),
        ] {
            assert!(!connection_failed(&error));
            let delay = retry.settle(now, &error, false) - now;
            assert_eq!(delay, Duration::from_secs(seconds));
        }
        assert_eq!(retry.failures, [0, 3]);
        retry.settle(now, &failure(Failure::Content), true);
        assert_eq!(retry.failures, [0, 1]);
        for error in [
            BtError::Timeout,
            BtError::Encryption,
            BtError::HandshakeInterrupted,
        ] {
            let result = Err(error);
            assert!(!connection_failed(&result));
            retry.settle(now, &result, false);
        }
        assert_eq!(retry.failures, [3, 1]);
    }

    #[test]
    fn failed_download_delays_the_peer_across_discovery_sources() {
        let activity = Activity::default();
        activity.state.established(Instant::now());
        activity
            .state
            .running(crate::network::PeerOperation::Download);
        let now = Instant::now();
        let mut retry = Retry::default();
        let refused = Err(BtError::Network(NetworkError::Failed(Failure::Refused)));
        let mut next = retry.record(now, &refused, &Activity::default(), Priority::Ordinary);
        assert_eq!(next - now, Duration::from_secs(10));
        // 每轮握手都成功，后续超时和中断仍与此前的拨号共用一个计数。
        for (failure, seconds) in [
            (BtError::Timeout, 20),
            (BtError::Integrity(7), 60),
            (BtError::Io(ErrorKind::ConnectionReset), 30),
            (BtError::Proof, 120),
            (BtError::Timeout, 40),
            (BtError::HashConflict(2), 180),
        ] {
            let until = retry.record(next, &Err(failure), &activity, Priority::Ordinary);
            assert_eq!(until - next, Duration::from_secs(seconds));
            for priority in [Priority::Ordinary, Priority::Invited] {
                assert_eq!(retry.ready_at(priority, next), until);
            }
            next = until;
        }
    }

    #[test]
    fn local_pressure_does_not_raise_remote_backoff_and_verified_progress_resets_it() {
        let now = Instant::now();
        let mut retry = Retry::default();
        let failure = Err(BtError::Timeout);
        retry.settle(now, &failure, false);
        retry.settle(now, &Err(BtError::Integrity(1)), false);
        retry.settle(now, &Err(BtError::Network(NetworkError::Capacity)), false);
        retry.settle(now, &Err(BtError::Cancelled), false);
        let at = now + Duration::from_secs(45);
        let blocked = Err(BtError::Network(NetworkError::RetryAt(at)));
        assert_eq!(retry.settle(now, &blocked, false), at);
        assert_eq!(
            retry.settle(now, &Ok(None), false),
            now + Duration::from_secs(10)
        );
        assert_eq!(retry.failures, [1, 1]);
        assert_eq!(
            retry.settle(now, &failure, false) - now,
            Duration::from_secs(20)
        );
        // 同一连接交付一片后再次超时，只计入交付后的这次失败。
        let activity = Activity::default();
        activity
            .verified
            .store(true, std::sync::atomic::Ordering::Relaxed);
        let until = retry.record(now, &failure, &activity, Priority::Ordinary);
        assert_eq!(until - now, Duration::from_secs(10));
        assert_eq!(retry.failures, [1, 0]);
    }

    #[test]
    fn pause_preserves_backoff_unless_the_peer_delivered_a_verified_piece() {
        let mut pool = PeerPool::default();
        let key = SocketAddr::from(([127, 0, 0, 1], 6881));
        let now = Instant::now();
        let activity = Activity::default();
        let retry = pool.retry.entry(key).or_default();
        let until = retry.record(now, &Err(BtError::Timeout), &activity, Priority::Ordinary);
        pool.finish_paused(key, &activity);
        assert_eq!(pool.retry[&key].until, Some(until));
        assert_eq!(pool.retry[&key].failures, [1, 0]);
        activity
            .verified
            .store(true, std::sync::atomic::Ordering::Relaxed);
        pool.finish_paused(key, &activity);
        assert_eq!(pool.retry[&key].until, None);
        assert_eq!(pool.retry[&key].failures, [0; 2]);
    }
}

#[cfg(test)]
#[test]
fn adaptive_peer_state_survives_reconnect_and_ignores_rejection() {
    use crate::bt::adaptive::Operation;
    let mut retry = Retry::default();
    let mut a = Activity::default();
    a.timeout.get_mut().unwrap().success(Duration::from_secs(2));
    retry.record(
        Instant::now(),
        &Err(BtError::Timeout),
        &a,
        Priority::Ordinary,
    );
    assert_eq!(
        retry.timeout.budget(Operation::Block),
        Duration::from_millis(10500)
    );
    let mut b = Activity::default();
    *b.timeout.get_mut().unwrap() = retry.timeout;
    retry.record(
        Instant::now(),
        &Err(BtError::MetadataRejected),
        &b,
        Priority::Ordinary,
    );
    assert_eq!(
        retry.timeout.budget(Operation::Block),
        Duration::from_millis(10500)
    );
    b.timeout.get_mut().unwrap().success(Duration::from_secs(1));
    retry.record(
        Instant::now(),
        &Err(BtError::Cancelled),
        &b,
        Priority::Ordinary,
    );
    assert_eq!(
        retry.timeout.budget(Operation::Block),
        Duration::from_secs(4)
    );
}
