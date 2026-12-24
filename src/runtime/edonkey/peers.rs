//! 断线后的排位不占连接。每轮仅调度当前仍获授权的候选，独立记录各条回调路径的退避。
use super::{Ed2kCallback, Ed2kConfig, Ed2kError, Result, Task, server, services::Files};
use crate::ed2k::inbound::{Expected, Inbox, Pending};
use crate::{
    Error,
    network::{AttemptId, Limits, NetworkError, Path},
};
use futures_util::{StreamExt, future::BoxFuture, stream::FuturesUnordered};
use std::{
    collections::{HashMap, HashSet},
    net::SocketAddrV4,
    sync::Arc,
    time::Duration,
};
use tokio::time::Instant;

#[derive(Clone)]
pub(super) enum Delivery {
    External(super::Ed2kIncoming),
    Shared(Inbox),
}
impl Delivery {
    async fn receive(self, attempt: AttemptId, target: Ed2kCallback) -> std::io::Result<Pending> {
        match self {
            Self::External(f) => f(target).await.map(Pending::raw),
            Self::Shared(queue) => {
                queue
                    .wait(
                        attempt,
                        match target {
                            Ed2kCallback::Server(p) => {
                                Expected::Server(p.endpoint(), p.user_hash())
                            }
                            Ed2kCallback::Kad(p) => Expected::Kad(p.peer(), p.user_hash()),
                        },
                    )
                    .await
            }
        }
    }
}

#[derive(Clone, Copy, Eq, Hash, PartialEq)]
enum Key {
    Direct(SocketAddrV4),
    Server(server::Endpoint),
    Kad([u8; 16], Path, SocketAddrV4),
}
type Attempt = BoxFuture<'static, (Key, Result<()>)>;

#[derive(Default)]
pub(super) struct Peers {
    busy: HashSet<Key>,
    retry: HashMap<Key, Instant>,
    pending: FuturesUnordered<Attempt>,
}

/// 一次填充只允许一个回调等待者。直连、UDP 重询和回调仍须分别通过底层准入。
struct Round<'a> {
    peers: &'a mut Peers,
    known: HashSet<Key>,
    limit: usize,
    next: Option<Instant>,
    now: Instant,
    callback: bool,
}
impl Round<'_> {
    fn ready(&mut self, key: Key, due: Instant) -> bool {
        let callback = !matches!(key, Key::Direct(_));
        if self.peers.busy.len() >= self.limit
            || self.peers.busy.contains(&key)
            || (callback && self.callback)
        {
            return false;
        }
        let at = self
            .peers
            .retry
            .get(&key)
            .copied()
            .unwrap_or(self.now)
            .max(due);
        if at > self.now {
            self.next = Some(self.next.map_or(at, |t| t.min(at)));
            return false;
        }
        self.callback |= callback;
        self.peers.busy.insert(key);
        true
    }
    fn push(&self, key: Key, work: impl Future<Output = Result<()>> + Send + 'static) {
        self.peers
            .pending
            .push(Box::pin(async move { (key, work.await) }));
    }

    fn callbacks(
        &mut self,
        files: &Files,
        cfg: &Ed2kConfig,
        deadline: Instant,
        incoming: Option<&Delivery>,
    ) -> Result<()> {
        let Some(incoming) = incoming else {
            return Ok(());
        };
        let c = cfg.connection;
        if let Some(s) = &files.server
            && matches!(s.tracking.server_state(), server::State::Online(session) if !session.low_id())
        {
            for peer in s.tracking.report()?.peers {
                if !matches!(peer.endpoint(), server::Endpoint::LowId { .. })
                    || c.expected_user
                        .zip(peer.user_hash())
                        .is_some_and(|(a, b)| a != b)
                {
                    continue;
                }
                let key = Key::Server(peer.endpoint());
                self.known.insert(key);
                if !self.ready(key, self.now) {
                    continue;
                }
                let tracking = s.tracking.clone();
                let deliver = incoming.clone();
                self.push(key, async move {
                    tracking
                        .callback_via(&peer, c, deadline, |id| {
                            deliver.receive(id, Ed2kCallback::Server(peer.clone()))
                        })
                        .await
                });
            }
        }
        if let Some(k) = &files.kad
            && let Some(report) = &k.report
        {
            for peer in &report.callbacks {
                if c.expected_user.is_some_and(|u| u != peer.user_hash()) {
                    continue;
                }
                let key = Key::Kad(peer.user_hash(), peer.path(), peer.target());
                self.known.insert(key);
                if !self.ready(key, self.now) {
                    continue;
                }
                let tracking = k.tracking.clone();
                let peer = peer.clone();
                let deliver = incoming.clone();
                self.push(key, async move {
                    tracking
                        .callback_via(&peer, c, deadline, |id| {
                            deliver.receive(id, Ed2kCallback::Kad(peer.clone()))
                        })
                        .await
                });
            }
        }
        Ok(())
    }
}

impl Peers {
    pub fn idle(&self) -> bool {
        self.pending.is_empty()
    }

    pub fn fill(
        &mut self,
        task: &Arc<Task>,
        cfg: &Ed2kConfig,
        files: &Files,
        limits: Limits,
        epoch: u64,
        delivery: Option<&Delivery>,
    ) -> Result<Option<Instant>> {
        let mut candidates = task.candidates(
            cfg.connection,
            files.server.as_ref().map(|s| s.tracking.as_ref()),
            files
                .kad
                .as_ref()
                .and_then(|k| Some((k.tracking.as_ref(), k.report.as_ref()?))),
        )?;
        let mut known: HashSet<_> = candidates
            .iter()
            .map(|p| Key::Direct(p.address()))
            .collect();
        for &addr in &cfg.direct {
            if (cfg.allow)(addr) && known.insert(Key::Direct(addr)) {
                candidates.push(task.explicit(addr, cfg.connection, cfg.allow.clone(), epoch));
            }
        }
        let positions: HashMap<_, _> = task
            .queue_positions()
            .into_iter()
            .map(|p| (p.address, p))
            .collect();
        let now = Instant::now();
        let deadline = now + cfg.session_timeout;
        let mut round = Round {
            known,
            limit: limits.per_task.min(limits.connections).min(limits.sources),
            callback: self.busy.iter().any(|k| !matches!(k, Key::Direct(_))),
            peers: self,
            now,
            next: None,
        };
        for peer in candidates {
            let addr = peer.address();
            let key = Key::Direct(addr);
            let position = positions.get(&addr.into()).copied();
            if !round.ready(key, position.map_or(now, |p| p.retry_at)) {
                continue;
            }
            if cfg.udp_reask
                && let Some(p) = position
                && let Some(udp) = p.udp
                && task.udp_ready(p)
                && (cfg.allow)(udp)
            {
                let task = task.clone();
                let allow = cfg.allow.clone();
                round.push(key, async move {
                    task.reask_udp(p, allow, deadline).await.map(|_| ())
                });
            } else {
                round.push(key, peer.connect(deadline));
            }
        }
        round.callbacks(files, cfg, deadline, delivery)?;
        // 只记住当前快照仍有的端点。轮换大量地址不会累积历史重试条目。
        round
            .peers
            .retry
            .retain(|key, until| *until > now && round.known.contains(key));
        Ok(round.next)
    }

    pub async fn finished(&mut self, limits: Limits) -> Result<()> {
        let Some((key, result)) = self.pending.next().await else {
            return std::future::pending().await;
        };
        self.busy.remove(&key);
        let now = Instant::now();
        let until = match result {
            Err(Ed2kError::Network(NetworkError::RetryAt(at))) => {
                at.max(now + Duration::from_millis(200))
            }
            Err(
                Ed2kError::Network(NetworkError::Capacity)
                | Ed2kError::Kernel(Error::Busy | Error::Draining),
            ) => now + Duration::from_millis(500),
            Err(
                Ed2kError::Handshake
                | Ed2kError::Wire
                | Ed2kError::Integrity(_)
                | Ed2kError::HashSet
                | Ed2kError::Compression,
            ) => now + Duration::from_secs(300),
            _ if !matches!(key, Key::Direct(_)) => now + Duration::from_secs(60),
            _ => now + limits.retry.max(Duration::from_secs(1)),
        };
        self.retry.insert(key, until);
        result
    }
}
