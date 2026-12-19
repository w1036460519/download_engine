//! 拨号仍须经过 Peer 的来源复查、网络准入和共享正文窗口。这里仅限制待推进的会话。
use super::BtConfig;
use crate::{
    Error,
    bt::{BtError, Metadata, Peer, Swarm, UtpEndpoint, discovery::Live},
    network::{Limits, NetworkError},
};
use futures_util::{StreamExt, future::BoxFuture, stream::FuturesUnordered};
use std::{
    collections::{HashMap, HashSet},
    net::SocketAddr,
    time::Duration,
};
use tokio::time::Instant;

type Key = (Swarm, SocketAddr);
type Outcome = Result<Option<Metadata>, BtError>;

pub(super) struct Peers {
    limits: Limits,
    epoch: u64,
    utp: Option<UtpEndpoint>,
    resolving: bool,
    busy: HashSet<Key>,
    retry: HashMap<Key, Instant>,
    pending: FuturesUnordered<BoxFuture<'static, (Key, Outcome)>>,
}

impl Peers {
    pub fn new(limits: Limits, epoch: u64, utp: Option<UtpEndpoint>, resolving: bool) -> Self {
        Self {
            limits,
            epoch,
            utp,
            resolving,
            busy: HashSet::new(),
            retry: HashMap::new(),
            pending: FuturesUnordered::new(),
        }
    }

    pub fn busy(&self) -> bool {
        !self.pending.is_empty()
    }

    pub fn fill(&mut self, live: &Live<'_>, config: &BtConfig) -> Option<Instant> {
        let limit = if self.resolving {
            1
        } else {
            self.limits.per_task.min(self.limits.connections)
        };
        if self.pending.len() >= limit {
            return None;
        }
        let now = Instant::now();
        let mut next: Option<Instant> = None;
        let candidates = live.peers(self.epoch, self.limits.sources);
        let available: HashSet<_> = candidates.iter().map(key).collect();
        self.retry.retain(|k, t| *t > now && available.contains(k));
        for peer in candidates {
            if self.pending.len() >= limit {
                return None;
            }
            let k = key(&peer);
            if let Some(&until) = self.retry.get(&k) {
                next = Some(next.map_or(until, |at| at.min(until)));
                continue;
            }
            if !self.busy.insert(k) {
                continue;
            }
            let connection = config.connection;
            let endpoint = self.utp.clone();
            let deadline = now + config.session_timeout;
            let resolving = self.resolving;
            self.pending.push(Box::pin(async move {
                let result = match (resolving, endpoint) {
                    (true, None) => peer.fetch(connection, deadline).await.map(Some),
                    (true, Some(ep)) => peer.fetch_utp(&ep, connection, deadline).await.map(Some),
                    (false, None) => peer.connect(connection, deadline).await.map(|()| None),
                    (false, Some(ep)) => peer
                        .connect_utp(&ep, connection, deadline)
                        .await
                        .map(|()| None),
                };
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
        let now = Instant::now();
        // 即使对端在握手后正常关闭，也要给其它候选机会，避免占满拨号预算。
        let until = match result {
            Err(BtError::Network(NetworkError::RetryAt(at))) => {
                at.max(now + Duration::from_millis(200))
            }
            Err(
                BtError::Network(NetworkError::Capacity)
                | BtError::Kernel(Error::Busy | Error::Draining),
            ) => now + Duration::from_millis(500),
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
