//! 在最近的索引节点上查源或发布。网络请求与来自索引的 TCP 来源分别审核。
use super::{Action, BACKOFF, Peer, REPUBLISH, REQUERY, SourceReport};
use crate::{
    ed2k::{
        Ed2kError, LEGACY_MAX, PeerPolicy, Result,
        kad::{
            Addr, Callback, Id, Lookup, eligible,
            rpc::Calls,
            valid,
            wire::{self, Answer, Request, source::Record},
        },
    },
    network::{KadRound, NetworkError},
};
use futures_util::{StreamExt, stream};
use std::{
    sync::{Arc, atomic::Ordering},
    time::Duration,
};
use tokio::time::Instant;
pub(super) struct Work {
    pub lookup: Lookup,
    pub publication: Option<(wire::source::Kind, u64)>,
    pub size: u64,
    pub user: Id,
    pub crypt: crate::ed2k::PeerCrypt,
    pub owner: Arc<()>,
    pub allow: PeerPolicy,
}

impl Work {
    pub async fn run(&self, round: &KadRound) -> Result<SourceReport> {
        let core = &self.lookup.core;
        let target = self.lookup.target;
        let publish = self.publication.is_some();
        let routes = self
            .lookup
            .route(
                round,
                if publish {
                    wire::STORE
                } else {
                    wire::FIND_VALUE
                },
            )
            .await?;
        let calls = Calls::new(core, round);
        let usable = routes.closest.into_iter().filter(|n| {
            eligible(n.id, target, n.address)
                && if let Some((kind, generation)) = self.publication {
                    n.version >= 4
                        && core.publishable(
                            target,
                            kind,
                            generation,
                            self.user,
                            Some(*n.address.ip()),
                        )
                } else {
                    n.version >= 3
                }
        });
        let mut active = stream::iter(usable)
            .map(|node| {
                let req = if let Some((kind, generation)) = self.publication {
                    Request::Publish {
                        target,
                        generation,
                        record: Record {
                            kind,
                            user: self.user,
                            address: Addr::new(*core.local.address.ip(), core.local.tcp_port),
                            udp: core.local.address.port(),
                            size: Some(self.size),
                            large: self.size > LEGACY_MAX,
                            options: self.crypt.flags()
                                | if kind == wire::source::Kind::Udp {
                                    8
                                } else {
                                    0
                                },
                        },
                    }
                } else {
                    Request::Sources {
                        target,
                        receiver: node.id,
                        size: self.size,
                    }
                };
                // 空索引通常不回复，不能用它判定路由失效。
                let response = calls.request(node.address, req, Some(node));
                async move { (node.address, response.await) }
            })
            .buffer_unordered(3);
        let mut answers = 0;
        let mut highest_load = None;
        let mut peers: Vec<Peer> = Vec::new();
        let mut callbacks = Vec::new();
        loop {
            // 空索引可以保持静默。已有可用结果时给其它索引留出一个短窗口，避免其拖过整轮期限。
            let next = if !peers.is_empty() || !callbacks.is_empty() || highest_load.is_some() {
                tokio::time::timeout(Duration::from_millis(500), active.next())
                    .await
                    .unwrap_or(None)
            } else {
                active.next().await
            };
            let Some((from, next)) = next else {
                break;
            };
            match next {
                Ok(Answer::Published(_, load)) => {
                    highest_load = highest_load.max(Some(load));
                    answers += 1;
                }
                Ok(Answer::Sources(_, _, sources)) => {
                    answers += 1;
                    for r in sources {
                        if peers.len() + callbacks.len() >= round.sources.min(256) {
                            break;
                        }
                        if r.user == self.user
                            || !r.supports(self.size)
                            || !valid(r.address)
                            || !(self.allow)(r.address)
                        {
                            continue;
                        }
                        if r.kind != wire::source::Kind::Direct {
                            // 公网索引不能为内网地址提供回调信令授权。
                            if crate::network::ipv4_scope(*from.ip())
                                != crate::network::ipv4_scope(*r.address.ip())
                            {
                                continue;
                            }
                            Callback::collect(
                                &mut callbacks,
                                core,
                                r,
                                &self.owner,
                                round,
                                &self.allow,
                                Instant::now() + REQUERY,
                            );
                            continue;
                        }
                        if peers
                            .iter()
                            .any(|p| p.record.user == r.user || p.record.address == r.address)
                        {
                            continue;
                        }
                        peers.push(Peer {
                            record: r,
                            owner: self.owner.clone(),
                            grant: round.cancel.clone(),
                            until: Instant::now() + REQUERY,
                        });
                    }
                }
                Err(Ed2kError::Timeout | Ed2kError::Network(NetworkError::Policy)) => {}
                Err(e) => return Err(e),
                _ => return Err(Ed2kError::Wire),
            }
        }
        if round.cancel.is_cancelled() {
            return Err(Ed2kError::Cancelled);
        }
        if let Some((kind, generation)) = self.publication
            && !core.publishable(target, kind, generation, self.user, None)
        {
            return Err(Ed2kError::Cancelled);
        }
        let requests = calls.sent.load(Ordering::Relaxed);
        if requests == 0 {
            return Err(Ed2kError::NoRoute);
        }
        callbacks.retain(|c| c.allowed(core, &self.allow));
        peers.retain(|p| (self.allow)(p.record.address));
        let next = Instant::now()
            + if answers == 0 {
                BACKOFF
            } else if publish {
                REPUBLISH
            } else {
                REQUERY
            };
        core.files.lock().unwrap().due.insert(
            (target, publish),
            super::Clock {
                due: next,
                earliest: Instant::now() + BACKOFF,
                kind: self.publication.map(|(kind, _)| kind),
            },
        );
        Ok(SourceReport {
            highest_load,
            action: if publish {
                Action::Publish
            } else {
                Action::Search
            },
            peers,
            callbacks,
            requests,
            responses: answers,
            next,
        })
    }
}
