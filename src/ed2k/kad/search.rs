//! 每轮只保留有限个最近候选。先验证转介，再以目标 ID 查询，只有直接应答才能刷新路由。
use super::{
    Addr, Contact, Core, Ed2kError, Id, Lookup, Report, Result,
    routing::{K, distance},
    rpc::Calls,
    wire::{Answer, FIND, FIND_VALUE, Request},
};
use crate::network::{KadRound, NetworkError};
use futures_util::{StreamExt, stream::FuturesUnordered};
use std::{collections::HashSet, io, sync::atomic::Ordering};

const PARALLEL: usize = 3;
const MAX_VISITS: usize = 32;
const MAX_CANDIDATES: usize = 64;

enum Probe {
    Seed(Addr), // 只有端点，先请求引导
    Node(Contact),
}

struct Found {
    node: Contact,
    referrals: Vec<Contact>, // 仅供本轮挑选候选，不能直接写入路由表
}

pub(super) fn challenge(target: Id) -> Result<Id> {
    let mut id = [0; 16];
    while id == [0; 16] || id == target {
        getrandom::fill(&mut id).map_err(|_| Ed2kError::Io(io::ErrorKind::Other))?;
    }
    Ok(id)
}

impl Calls<'_> {
    async fn visit(&self, probe: Probe, target: Id, count: u8) -> Result<Found> {
        let (node, mut referrals) = match probe {
            Probe::Seed(address) => {
                let Answer::Bootstrap(sender, nodes) =
                    self.request(address, Request::Bootstrap, None).await?
                else {
                    return Err(Ed2kError::Wire);
                };
                (sender, nodes)
            }
            Probe::Node(node) => (node, Vec::new()),
        };
        let known = {
            let table = self.core.table.lock().unwrap();
            if !table.compatible(node) {
                return Err(Ed2kError::NoRoute);
            }
            table.known(node.address)
        };
        // 明文 Kad2 的应答只回显目标。随机目标用于证明能接收该端点的数据，不证明身份。
        if !known {
            self.request(
                node.address,
                Request::Find {
                    target: challenge(target)?,
                    receiver: node.id,
                    count: FIND_VALUE,
                },
                Some(node),
            )
            .await?;
        }
        let Answer::Found(_, nodes) = self
            .request(
                node.address,
                Request::Find {
                    target,
                    receiver: node.id,
                    count,
                },
                Some(node),
            )
            .await?
        else {
            return Err(Ed2kError::Wire);
        };
        if self.round.cancel.is_cancelled() {
            return Err(Ed2kError::Cancelled);
        }
        if !self.core.table.lock().unwrap().confirm(node) {
            return Err(Ed2kError::NoRoute);
        }
        referrals.extend(nodes);
        Ok(Found { node, referrals })
    }
}

struct Search {
    target: Id,
    pending: Vec<Contact>, // 最远的排在前面，每次从尾部取最近候选
    visited: HashSet<Addr>,
    ids: HashSet<Id>,
    answered: Vec<Contact>,
    seeds: std::vec::IntoIter<Addr>,
}

impl Search {
    fn new(core: &Core, target: Id) -> Self {
        let mut pending = core.table.lock().unwrap().nearest(target);
        pending.retain(|n| core.allowed(n.address));
        pending.truncate(MAX_CANDIDATES);
        pending.reverse();
        Self {
            target,
            pending,
            visited: HashSet::new(),
            ids: HashSet::new(),
            answered: Vec::new(),
            seeds: core.settings.bootstrap.clone().into_iter(),
        }
    }

    fn next(&mut self, core: &Core, idle: bool) -> Option<Probe> {
        if self.visited.len() >= MAX_VISITS {
            return None;
        }
        while let Some(n) = self.pending.pop() {
            if self.answered.len() == K
                && distance(n.id, self.target) >= distance(self.answered[K - 1].id, self.target)
            {
                self.pending.clear();
                return None;
            }
            if !core.allowed(n.address)
                || self.ids.contains(&n.id)
                || !self.visited.insert(n.address)
            {
                continue;
            }
            self.ids.insert(n.id);
            return Some(Probe::Node(n));
        }
        // 路由表可用时不反复打扰引导端点。全部失效后才退回种子。
        if self.answered.is_empty() && (idle || self.ids.is_empty()) {
            for addr in &mut self.seeds {
                if core.allowed(addr) && self.visited.insert(addr) {
                    return Some(Probe::Seed(addr));
                }
            }
        }
        None
    }

    fn accept(&mut self, core: &Core, found: Found) {
        if self.answered.iter().any(|n| n.id == found.node.id) {
            return;
        }
        self.ids.insert(found.node.id);
        self.answered.push(found.node);
        self.answered
            .sort_unstable_by_key(|n| distance(n.id, self.target));
        self.answered.truncate(K);
        for node in found.referrals {
            if self.ids.contains(&node.id)
                || self.visited.contains(&node.address)
                || self
                    .pending
                    .iter()
                    .any(|n| n.id == node.id || n.address == node.address)
                || !core.allowed(node.address)
            {
                continue;
            }
            let table = core.table.lock().unwrap();
            if !table.compatible(node) || table.known(node.address) {
                continue;
            }
            drop(table);
            let index = self
                .pending
                .partition_point(|n| distance(n.id, self.target) > distance(node.id, self.target));
            self.pending.insert(index, node);
            if self.pending.len() > MAX_CANDIDATES {
                self.pending.remove(0);
            }
        }
    }
}

impl Lookup {
    pub(super) async fn run(&self, round: &KadRound) -> Result<Report> {
        self.route(round, FIND).await
    }
    pub(super) async fn route(&self, round: &KadRound, count: u8) -> Result<Report> {
        let calls = Calls::new(&self.core, round);
        let mut search = Search::new(&self.core, self.target);
        let mut active = FuturesUnordered::new();
        loop {
            while active.len() < PARALLEL {
                let Some(probe) = search.next(&self.core, active.is_empty()) else {
                    break;
                };
                active.push(calls.visit(probe, self.target, count));
            }
            let Some(result) = active.next().await else {
                break;
            };
            match result {
                Ok(found) => search.accept(&self.core, found),
                Err(
                    Ed2kError::Timeout
                    | Ed2kError::Capability
                    | Ed2kError::NoRoute
                    | Ed2kError::Io(
                        io::ErrorKind::HostUnreachable
                        | io::ErrorKind::NetworkUnreachable
                        | io::ErrorKind::ConnectionRefused
                        | io::ErrorKind::ConnectionReset,
                    )
                    | Ed2kError::Network(NetworkError::Policy),
                ) => {}
                Err(e) => return Err(e),
            }
        }
        if round.cancel.is_cancelled() {
            return Err(Ed2kError::Cancelled);
        }
        search.answered.retain(|n| self.core.allowed(n.address));
        if search.answered.is_empty() {
            return Err(Ed2kError::NoRoute);
        }
        Ok(Report {
            closest: search.answered,
            requests: calls.sent.load(Ordering::Relaxed),
            timeouts: calls.timeouts.load(Ordering::Relaxed),
        })
    }
}
