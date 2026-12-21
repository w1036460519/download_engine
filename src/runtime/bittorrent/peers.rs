//! 拨号仍须经过 Peer 的来源复查、网络准入和共享正文窗口。这里仅限制待推进的会话。
mod schedule;
use super::{BtConfig, BtUtp};
use crate::{
    EngineHandle, Error, TaskId,
    bt::{BtError, Config, Metadata, Peer, Swarm, UtpEndpoint, bt_log, discovery::Live},
    network::{Failure, Limits, NetworkError},
};
use futures_util::{StreamExt, future::BoxFuture, stream::FuturesUnordered};
use schedule::{Entry, Priority, Schedule};
use std::{collections::HashMap, net::SocketAddr, sync::Arc, time::Duration};
use tokio::time::Instant;

pub(super) type Key = (Swarm, SocketAddr);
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
        resolving: bool,
        config: Config,
        deadline: Instant,
        epoch: u64,
    ) -> Outcome {
        let ep = match self {
            Self::Tcp => return attempt(peer, resolving, None, config, deadline).await,
            Self::Utp(ep) => ep.clone(),
            Self::TcpFirst(port, h) => {
                if !peer.invited() {
                    let result = attempt(peer, resolving, None, config, deadline).await;
                    if !connection_failed(&result)
                        || Instant::now() >= deadline
                        || h.network().epoch() != epoch
                    {
                        return result;
                    }
                }
                port.endpoint(h).await?
            }
        };
        // C 已收到一次性邀请，直接从共享 UDP 端口建连，避免浪费会合窗口。
        if !resolving && peer.invited() {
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

/// 任务级重试记录。暂停保留已握手连接，换网才清理旧地址和重试时钟。
#[derive(Default)]
pub(super) struct PeerPool {
    /// 同一地址反复被发现不会提前结束退避。
    retry: HashMap<Key, Retry>,
    /// 提供过有效元数据的站点在首次正文拨号时优先。
    preferred: Option<Key>,
}

#[derive(Default, Clone, Copy)]
struct Retry {
    /// 区分连接、无数据和协议失败，避免不同阶段反复抬高同一计数。
    failures: [u8; 3],
    until: Option<Instant>,
    /// 已用过 PEX 的优先机会。曾由 Tracker 单独尝试的地址仍可在原退避到期后提权一次。
    tried_pex: bool,
}

impl Retry {
    fn priority(self, peer: &Peer) -> Priority {
        Priority::new(peer.invited(), peer.has_pex(), self.tried_pex)
    }

    /// 本地排队及暂停均不累计远端失败。网络层的 RetryAt 是最早重试下界。
    fn settle(&mut self, now: Instant, result: &Outcome, progress: bool) -> Instant {
        if progress {
            self.failures = [0; 3];
        }
        let (class, base, cap): (usize, u64, u64) = match result {
            Ok(Some(_)) => {
                *self = Self::default();
                return now;
            }
            Ok(None) => (0, 10, 60),
            Err(BtError::Network(NetworkError::RetryAt(at))) => {
                return (*at).max(now + Duration::from_millis(200));
            }
            Err(BtError::Network(NetworkError::Failed(Failure::Timeout))) => (0, 15, 1800),
            Err(
                BtError::Network(NetworkError::Failed(Failure::Refused | Failure::Unreachable))
                | BtError::Io(_),
            ) => (0, 10, 1800),
            Err(
                BtError::Timeout
                | BtError::HandshakeInterrupted
                | BtError::Handshake
                | BtError::Encryption,
            ) => (1, 30, 1800),
            Err(
                BtError::Integrity(_)
                | BtError::Proof
                | BtError::Identity
                | BtError::Wire
                | BtError::MetadataRejected,
            ) => (2, 300, 7200),
            _ => return now + Duration::from_millis(500),
        };
        let failures = &mut self.failures[class];
        let seconds = (base << (*failures).min(10)).min(cap);
        *failures = failures.saturating_add(1);
        let jitter = u64::from(getrandom::u32().unwrap_or_default()) % (seconds * 100 + 1);
        now + Duration::from_millis((seconds * 1000 + jitter).min(cap * 1000))
    }
}

/// 当前活动阶段的候选授权和有序队列。每个地址只占一个队列位置或一个连接。
pub(super) struct Peers<'a> {
    pool: &'a mut PeerPool,
    task: TaskId,
    attempts: u64,
    capacity_retry: Option<Instant>,
    limits: Limits,
    epoch: u64,
    transport: Transport,
    resolving: bool,
    busy: HashMap<Key, Arc<crate::bt::discovery::Activity>>,
    candidates: HashMap<Key, Peer>,
    scheduled: Schedule,
    pending: FuturesUnordered<BoxFuture<'static, (Entry, Outcome)>>,
}

impl<'a> Peers<'a> {
    pub fn new(
        task: TaskId,
        limits: Limits,
        epoch: u64,
        transport: Transport,
        resolving: bool,
        pool: &'a mut PeerPool,
    ) -> Self {
        Self {
            pool,
            task,
            attempts: 0,
            capacity_retry: None,
            limits,
            epoch,
            transport,
            resolving,
            busy: HashMap::new(),
            scheduled: Default::default(),
            candidates: Default::default(),
            pending: FuturesUnordered::new(),
        }
    }

    pub fn busy(&self) -> bool {
        !self.pending.is_empty()
    }

    /// 仅在发现源变化时合并快照。拨号前仍由 Peer 独立核验授权。
    pub fn refresh(&mut self, live: &Live<'_>) {
        let now = Instant::now();
        let candidates = live.peers(self.epoch, self.limits.sources);
        self.candidates = candidates.into_iter().map(|p| (key(&p), p)).collect();
        // 允许暂时离开候选集的地址保留冷却，历史表仍受任务上限约束。
        self.pool.retry.retain(|k, r| {
            self.candidates.contains_key(k)
                || self.busy.contains_key(k)
                || r.until.is_some_and(|at| at > now)
        });
        self.scheduled
            .refresh(self.candidates.iter().filter_map(|(&key, peer)| {
                if self.busy.contains_key(&key) {
                    return None;
                }
                let retry = self.pool.retry.get(&key).copied().unwrap_or_default();
                let at = retry.until.unwrap_or(now);
                let at = if Some(key) == self.pool.preferred && at <= now {
                    now.checked_sub(Duration::from_secs(1)).unwrap_or(now)
                } else {
                    at
                };
                let priority = retry.priority(peer);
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
            if self.busy.contains_key(&entry.key) || !peer.current() {
                self.scheduled.discard(entry);
                continue;
            }
            if entry.priority != Priority::Ordinary {
                let priority = self
                    .pool
                    .retry
                    .get(&entry.key)
                    .copied()
                    .unwrap_or_default()
                    .priority(peer);
                if priority != entry.priority {
                    self.scheduled.discard(entry);
                    self.scheduled.insert(Entry { priority, ..entry });
                    continue;
                }
            }
            return Some(entry);
        }
    }

    pub fn fill(&mut self, config: &BtConfig, h: &EngineHandle) -> Option<Instant> {
        let mut limit = self.limits.per_task.min(self.limits.connections);
        if self.resolving {
            // 允许多个握手竞争，首份通过校验的元数据结束本轮并取消其余连接。
            limit = limit.min(4).min(self.limits.dialing);
        }
        if self.pending.len() >= limit {
            return None;
        }
        let now = Instant::now();
        // 候选在等待期间可能已过授权期限。没有可拨地址时不要挤掉暂停连接。
        let first = self.next_candidate(now)?;
        if first.at > now {
            return Some(first.at);
        }
        if self.capacity_retry.is_some_and(|at| at > now) {
            return self.capacity_retry;
        }
        // 这里只裁剪本轮待调度数。真正的地址、连接和速率准入仍由共享网络层原子检查。
        let network = h.network();
        let usage = network.usage();
        let free = self
            .limits
            .dialing
            .saturating_sub(usage.dialing)
            .min(self.limits.connections.saturating_sub(usage.occupied));
        if free == 0 {
            // 达到物理连接上限时，普通拨号尚未进入准入层。只为真正到期的候选让位。
            if usage.occupied >= self.limits.connections && usage.dialing < self.limits.dialing {
                network.make_room();
            }
            return Some(now + Duration::from_millis(250));
        }
        if let Some(at) = network.dial_retry() {
            return Some(at);
        }
        // 状态通知可能先于新建 Future 的第一次轮询，不能重复消费尚未反映到 usage 的空位。
        limit = limit
            .min(self.pending.len().saturating_add(free))
            .min(usage.connected.saturating_add(self.limits.dialing));
        if self.pending.len() >= limit {
            return Some(now + Duration::from_millis(250));
        }
        while let Some(entry) = self.next_candidate(now) {
            if entry.at > now {
                return Some(entry.at);
            }
            if self.pending.len() >= limit {
                return Some(now + Duration::from_millis(250));
            }
            self.scheduled.dispatch(entry, now);
            let k = entry.key;
            let mut peer = self.candidates[&k].clone();
            let activity = Arc::default();
            self.busy.insert(k, Arc::clone(&activity));
            peer.activity = Some(activity);
            let connection = config.connection;
            let transport = self.transport.clone();
            let deadline = now + config.session_timeout;
            let resolving = self.resolving;
            let epoch = self.epoch;
            self.attempts = self.attempts.saturating_add(1);
            let attempt = self.attempts;
            if entry.priority != Priority::Ordinary || attempt <= 4 || attempt.is_multiple_of(16) {
                bt_log!(
                    "peer.attempt task={} metadata={resolving} attempt={attempt} swarm={:?} candidates={} priority={:?}",
                    self.task.1,
                    k.0,
                    self.candidates.len(),
                    entry.priority
                );
            }
            self.pending.push(Box::pin(async move {
                let result = transport
                    .run(&peer, resolving, connection, deadline, epoch)
                    .await;
                (entry, result)
            }));
        }
        None
    }

    pub async fn finished(&mut self, paused: bool) -> Outcome {
        let Some((entry, result)) = self.pending.next().await else {
            return std::future::pending().await;
        };
        let key = entry.key;
        let activity = self.busy.remove(&key).expect("active peer");
        // 暂停本身不算失败。但在等待 B 答复时，直连已明确失败，继续后仍要保留其退避。
        if paused && !connection_failed(&result) {
            return result;
        }
        let now = Instant::now();
        if matches!(result, Ok(Some(_))) {
            self.pool.preferred = Some(key);
        }
        if matches!(result, Err(BtError::Network(NetworkError::Capacity)))
            || self.resolving && matches!(result, Err(BtError::Kernel(Error::Busy)))
        {
            self.capacity_retry = Some(now + Duration::from_millis(500));
        }
        if self.pool.retry.len() >= self.limits.sources
            && !self.pool.retry.contains_key(&key)
            && let Some(old) = self
                .pool
                .retry
                .iter()
                .filter(|(k, _)| !self.candidates.contains_key(k))
                .min_by_key(|(_, r)| r.until)
                .map(|(k, _)| *k)
        {
            self.pool.retry.remove(&old);
        }
        let retry = self.pool.retry.entry(key).or_default();
        // 以提交时的来源为准。连接等待期间收到另一份引荐不能消耗新的机会。
        if entry.priority == Priority::Pex
            && !matches!(
                result,
                Err(BtError::Network(
                    NetworkError::Capacity | NetworkError::RetryAt(_)
                ))
            )
        {
            retry.tried_pex = true;
        }
        if activity
            .connected
            .load(std::sync::atomic::Ordering::Relaxed)
        {
            retry.failures[0] = 0;
        }
        let until = retry.settle(
            now,
            &result,
            activity.verified.load(std::sync::atomic::Ordering::Relaxed),
        );
        retry.until = Some(until);
        if retry.failures.iter().any(|&n| n > 0) {
            bt_log!(
                "peer.retry task={} swarm={:?} failures={:?} wait_ms={}",
                self.task.1,
                key.0,
                retry.failures,
                until.saturating_duration_since(now).as_millis()
            );
        }
        if !paused && let Some(peer) = self.candidates.get(&key).filter(|p| p.current()) {
            self.scheduled.insert(Entry {
                at: until,
                key,
                priority: retry.priority(peer),
            });
        }
        result
    }
}

fn key(peer: &Peer) -> Key {
    (peer.swarm(), peer.address())
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn local_pressure_does_not_raise_remote_backoff_and_verified_progress_resets_it() {
        let now = Instant::now();
        let mut retry = Retry::default();
        let failure = Err(BtError::Timeout);
        let delay = retry.settle(now, &failure, false) - now;
        assert!((Duration::from_secs(30)..=Duration::from_secs(33)).contains(&delay));
        retry.settle(now, &Err(BtError::Network(NetworkError::Capacity)), false);
        retry.settle(now, &Err(BtError::Cancelled), false);
        assert_eq!(retry.failures, [0, 1, 0]);
        let delay = retry.settle(now, &failure, false) - now;
        assert!((Duration::from_secs(60)..=Duration::from_secs(66)).contains(&delay));
        for _ in 0..32 {
            retry.settle(now, &failure, false);
        }
        assert_eq!(
            retry.settle(now, &failure, false) - now,
            Duration::from_secs(1800)
        );
        retry.settle(now, &failure, true);
        assert_eq!(retry.failures, [0, 1, 0]);
    }
}
