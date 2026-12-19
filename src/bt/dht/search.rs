//! 迭代查找采用有限并发。未响应的转介仅是本轮线索，只有直接回答的节点能加入路由表。
use super::{
    Addr, Contact, Core, Failure, Id, Result, random,
    routing::{K, distance},
    valid,
    wire::Method,
};
use crate::network::Discovery;
use futures_util::{StreamExt, stream::FuturesUnordered};
use std::collections::{BTreeSet, HashSet};

const ALPHA: usize = 3;
const MAX_QUERIES: usize = 32;
const MAX_CANDIDATES: usize = 128;

#[derive(Default)]
pub(super) struct Search {
    pub peers: BTreeSet<Addr>,       // 只交付独立审核过的地址
    pub responses: usize,            // 本轮直接回答数
    tokens: Vec<(Contact, Vec<u8>)>, // 每份令牌只用于原目标和原地址
}

#[derive(Clone, Copy)]
struct Candidate {
    id: Option<Id>, // 引导提示没有预期 ID
    addr: Addr,
}

impl Core {
    // 请求结束时才统计失败；用户取消、地址拒绝、配额等待和本地超时不惩罚节点。
    async fn walk(&self, round: &Discovery, target: Id, find: bool, seeds: bool) -> Result<Search> {
        let mut queue: Vec<_> = self
            .table
            .lock()
            .unwrap()
            .nearest(target, None, false)
            .into_iter()
            .map(|n| Candidate {
                id: Some(n.id),
                addr: n.addr,
            })
            .collect();
        if seeds && !self.settings.bootstrap.is_empty() {
            let mut hints = self.settings.bootstrap.clone();
            let len = hints.len();
            hints.rotate_left(usize::from(random::<1>()?[0]) % len);
            queue.extend(
                hints
                    .into_iter()
                    .filter(|&addr| self.allowed(addr))
                    .map(|addr| Candidate { id: None, addr }),
            );
        }
        let mut result = Search::default();
        let mut visiting = FuturesUnordered::new();
        let mut addresses = HashSet::new();
        let mut ids = HashSet::new();
        let mut best = Vec::new();
        let mut sent = 0;
        loop {
            queue.sort_by_key(|c| {
                (
                    result.responses > 0 && c.id.is_none(),
                    c.id.map(|id| distance(id, target)),
                )
            });
            queue.truncate(MAX_CANDIDATES);
            while visiting.len() < ALPHA && sent < MAX_QUERIES && !queue.is_empty() {
                let c = queue.remove(0);
                if !self.allowed(c.addr) || addresses.contains(&c.addr) {
                    continue;
                }
                if c.id.is_none() && result.responses >= ALPHA {
                    continue;
                }
                if let Some(id) = c.id {
                    if id == self.local.id || ids.contains(&id) {
                        continue;
                    }
                    if best.len() >= K && distance(id, target) >= best[K - 1] {
                        continue;
                    }
                    ids.insert(id);
                }
                addresses.insert(c.addr);
                sent += 1;
                let method = if find {
                    Method::Find(target)
                } else {
                    Method::Get(target)
                };
                visiting.push(async move { (c, self.request(round, c.addr, c.id, method).await) });
            }
            let Some((candidate, response)) = visiting.next().await else {
                break;
            };
            let answer = match response {
                Ok(r) => r,
                Err(Failure::Timeout | Failure::Rejected) => continue,
                Err(e) => return Err(e),
            };
            if candidate.id.is_none() && !ids.insert(answer.id) {
                continue;
            }
            let node = Contact {
                addr: candidate.addr,
                id: answer.id,
            };
            best.push(distance(answer.id, target));
            best.sort_unstable();
            best.truncate(K);
            result.responses += 1;
            if let Some(nodes) = answer.nodes {
                for n in nodes {
                    if n.id == self.local.id
                        || ids.contains(&n.id)
                        || addresses.contains(&n.addr)
                        || !self.allowed(n.addr)
                        || queue
                            .iter()
                            .any(|other| other.addr == n.addr || other.id == Some(n.id))
                    {
                        continue;
                    }
                    queue.push(Candidate {
                        id: Some(n.id),
                        addr: n.addr,
                    });
                }
            }
            if !find {
                if let Some(token) = answer.token {
                    result.tokens.push((node, token));
                }
                if let Some(peers) = answer.values {
                    for peer in peers {
                        if result.peers.len() >= round.limits.sources.min(256) {
                            break;
                        }
                        if valid(peer)
                            && !(peer.ip() == self.local.addr.ip()
                                && peer.port() == self.settings.port.get())
                            && (self.settings.peer)(peer.into())
                        {
                            result.peers.insert(peer);
                        }
                    }
                }
            }
        }
        result.tokens.sort_by_key(|(n, _)| distance(n.id, target));
        result.tokens.truncate(K);
        Ok(result)
    }

    pub(super) async fn lookup(&self, round: &Discovery, target: Id) -> Result<Search> {
        let empty = self.table.lock().unwrap().len() == 0;
        if empty {
            self.walk(round, self.local.id, true, true).await?;
        } else {
            let refresh = self.table.lock().unwrap().refresh(random()?);
            if let Some((probe, oldest)) = refresh {
                if let Some(node) = oldest {
                    match self
                        .request(round, node.addr, Some(node.id), Method::Ping)
                        .await
                    {
                        Ok(_) | Err(Failure::Timeout | Failure::Rejected) => {}
                        Err(e) => return Err(e),
                    }
                }
                self.walk(round, probe, true, false).await?;
            }
        }
        let mut found = self.walk(round, target, false, false).await?;
        if found.responses == 0 && !empty && !self.settings.bootstrap.is_empty() {
            // 旧表失联时通过显式引导提示重建，不能永久卡在一组过期地址上。
            self.walk(round, self.local.id, true, true).await?;
            found = self.walk(round, target, false, false).await?;
        }
        if found.responses == 0 {
            return Err(Failure::NoRoute);
        }
        Ok(found)
    }

    pub(super) async fn publish(
        &self,
        round: &Discovery,
        target: Id,
        search: &mut Search,
    ) -> Result<usize> {
        let mut acknowledged = 0;
        let mut jobs = FuturesUnordered::new();
        loop {
            while !search.tokens.is_empty() && jobs.len() < ALPHA {
                let (node, token) = search.tokens.remove(0);
                jobs.push(self.request(
                    round,
                    node.addr,
                    Some(node.id),
                    Method::Announce {
                        target,
                        token,
                        port: self.settings.port.get(),
                    },
                ));
            }
            match jobs.next().await {
                Some(Ok(_)) => acknowledged += 1,
                Some(Err(Failure::Rejected | Failure::Timeout)) => {}
                Some(Err(e)) => return Err(e),
                None => return Ok(acknowledged),
            }
        }
    }
}
