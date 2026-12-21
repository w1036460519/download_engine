//! 拨号仍须经过 Peer 的来源复查、网络准入和共享正文窗口。这里仅限制待推进的会话。
use super::{BtConfig, BtUtp};
use crate::{
    EngineHandle, Error, TaskId,
    bt::{BtError, Config, Metadata, Peer, Swarm, UtpEndpoint, bt_log, discovery::Live},
    network::{Failure, Limits, NetworkError},
};
use futures_util::{StreamExt, future::BoxFuture, stream::FuturesUnordered};
use std::{
    collections::{HashMap, HashSet},
    net::SocketAddr,
    sync::Arc,
    time::Duration,
};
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

impl Transport {
    async fn run(
        &self,
        peer: &Peer,
        resolving: bool,
        config: Config,
        deadline: Instant,
        epoch: u64,
    ) -> Outcome {
        if let Self::Utp(ep) = self {
            return attempt(peer, resolving, Some(ep), config, deadline).await;
        }
        let result = attempt(peer, resolving, None, config, deadline).await;
        match (self, result) {
            (
                Self::TcpFirst(port, h),
                Err(BtError::Network(NetworkError::Failed(
                    Failure::Refused | Failure::Timeout | Failure::Unreachable,
                ))),
            ) if Instant::now() < deadline && h.network().epoch() == epoch => {
                // TCP 已释放。按需绑定共享端口，保留原截止时间，重新检查来源和连接额度。
                let ep = port.endpoint(h).await?;
                attempt(peer, resolving, Some(&ep), config, deadline).await
            }
            (_, other) => other,
        }
    }
}

pub(super) struct Peers<'a> {
    preferred: &'a mut Option<Key>,
    task: TaskId,
    attempts: u64,
    capacity_retry: Option<Instant>,
    limits: Limits,
    epoch: u64,
    transport: Transport,
    resolving: bool,
    busy: HashSet<Key>,
    retry: HashMap<Key, Instant>,
    pending: FuturesUnordered<BoxFuture<'static, (Key, Outcome)>>,
}

impl<'a> Peers<'a> {
    pub fn new(
        task: TaskId,
        limits: Limits,
        epoch: u64,
        transport: Transport,
        resolving: bool,
        preferred: &'a mut Option<Key>,
    ) -> Self {
        Self {
            preferred,
            task,
            attempts: 0,
            capacity_retry: None,
            limits,
            epoch,
            transport,
            resolving,
            busy: HashSet::new(),
            retry: HashMap::new(),
            pending: FuturesUnordered::new(),
        }
    }

    pub fn busy(&self) -> bool {
        !self.pending.is_empty()
    }

    pub fn fill(
        &mut self,
        live: &Live<'_>,
        config: &BtConfig,
        h: &EngineHandle,
    ) -> Option<Instant> {
        let mut limit = self.limits.per_task.min(self.limits.connections);
        if self.resolving {
            // 允许多个握手竞争，首份通过校验的元数据结束本轮并取消其余连接。
            limit = limit.min(4).min(self.limits.dialing);
        }
        if self.pending.len() >= limit {
            return None;
        }
        let now = Instant::now();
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
        let mut next: Option<Instant> = None;
        let mut candidates = live.peers(self.epoch, self.limits.sources);
        let available: HashSet<_> = candidates.iter().map(key).collect();
        self.retry.retain(|k, _| available.contains(k));
        // 提供过已验证元数据的对端优先，其次是尚未尝试过的地址。只排序仍有授权的候选。
        candidates.sort_by_key(|p| {
            let k = key(p);
            (Some(k) != *self.preferred, self.retry.get(&k).copied())
        });
        for peer in candidates {
            if self.pending.len() >= limit {
                return Some(now + Duration::from_millis(250));
            }
            let k = key(&peer);
            if let Some(&until) = self.retry.get(&k)
                && until > now
            {
                next = Some(next.map_or(until, |at| at.min(until)));
                continue;
            }
            if !self.busy.insert(k) {
                continue;
            }
            let connection = config.connection;
            let transport = self.transport.clone();
            let deadline = now + config.session_timeout;
            let resolving = self.resolving;
            let epoch = self.epoch;
            self.attempts = self.attempts.saturating_add(1);
            let attempt = self.attempts;
            if attempt <= 4 || attempt.is_multiple_of(16) {
                bt_log!(
                    "peer.attempt task={} metadata={resolving} attempt={attempt} swarm={:?} candidates={}",
                    self.task.1,
                    k.0,
                    available.len()
                );
            }
            self.pending.push(Box::pin(async move {
                let result = transport
                    .run(&peer, resolving, connection, deadline, epoch)
                    .await;
                (k, result)
            }));
        }
        next
    }

    pub async fn finished(&mut self) -> Outcome {
        let Some((key, result)) = self.pending.next().await else {
            return std::future::pending().await;
        };
        self.busy.remove(&key);
        if matches!(result, Ok(Some(_))) {
            *self.preferred = Some(key);
        }
        let now = Instant::now();
        // 即使对端在握手后正常关闭，也要给其它候选机会，避免占满拨号预算。
        let until = match result {
            Err(BtError::Network(NetworkError::RetryAt(at))) => {
                at.max(now + Duration::from_millis(200))
            }
            Err(
                BtError::Network(NetworkError::Capacity)
                | BtError::Kernel(Error::Busy | Error::Draining),
            ) => {
                let at = now + Duration::from_millis(500);
                // 额度暂时耗尽时，不要在同一轮对整个候选列表逐一申请。
                if matches!(result, Err(BtError::Network(NetworkError::Capacity)))
                    || self.resolving && matches!(result, Err(BtError::Kernel(Error::Busy)))
                {
                    self.capacity_retry = Some(at);
                }
                at
            }
            Err(
                BtError::Integrity(_)
                | BtError::Proof
                | BtError::Identity
                | BtError::Wire
                | BtError::Handshake
                | BtError::MetadataRejected,
            ) => now + Duration::from_secs(300),
            _ => now + self.limits.retry.max(Duration::from_secs(1)),
        };
        self.retry.insert(key, until);
        result
    }
}

fn key(peer: &Peer) -> Key {
    (peer.swarm(), peer.address())
}
