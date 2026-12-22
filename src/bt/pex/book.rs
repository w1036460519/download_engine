//! 按连接记录真实邻居和引荐关系。引荐列表与已验证的邻居分开，永远不直接转发引荐。
use super::{Settings, Swarm, reachable, wire::Delta};
use crate::network::ConnectionId;
use std::{
    collections::{HashMap, HashSet},
    net::SocketAddr,
};
use tokio_util::sync::CancellationToken;

#[derive(Clone, Copy)]
pub(super) struct Contact {
    pub swarm: Swarm,          // 握手最终协商的寻址版本
    pub remote: SocketAddr,    // 套接字实际对端
    pub local: SocketAddr,     // 本机接口与端口，用于排除自连接
    pub identity: [u8; 20],    // 仅用于避免向同一对端回送地址
    pub incoming: bool,        // 入站的临时源端口不可转发
    pub port: Option<u16>,     // 入站对端在扩展握手中声明的监听端口
    pub extension: Option<u8>, // 对端指定的发送编号
    pub reset: bool,           // 禁用后重新协商需要新的初始快照
    pub utp: bool,             // 仅标注亲自建立的 µTP 连接
    pub encrypted: bool,       // 仅转发对端的偏好
}
impl Contact {
    /// 出站 TCP 的本地临时端口与本机对外通告的监听端口可能不同。
    pub(super) fn is_local(&self, addr: SocketAddr, settings: &Settings) -> bool {
        addr == self.local
            || (addr.ip() == self.local.ip()
                && settings.port.is_some_and(|p| p.get() == addr.port()))
    }

    pub(super) fn endpoint(&self) -> Option<SocketAddr> {
        if self.incoming {
            Some(SocketAddr::new(self.remote.ip(), self.port?))
        } else {
            Some(self.remote)
        }
    }
}
pub(super) struct Lead {
    pub(super) reporters: HashSet<ConnectionId>, // 保留每个独立来源，一方退出不撤销其他来源
    grant: CancellationToken,                    // 最后一个引荐方离开时撤销在途拨号
}

pub(super) struct Outbound {
    pub code: u8,                     // 收件方指定的扩展编号
    pub remote: SocketAddr,           // 转发策略检查的收件方
    pub items: Vec<(SocketAddr, u8)>, // 地址及协议提示位
}

#[derive(Default)]
pub(super) struct Book {
    pub live: HashMap<ConnectionId, Contact>, // 完成握手且尚未退出的连接
    pub(super) punch: super::punch::State,
    pub(super) leads: HashMap<(Swarm, SocketAddr), Lead>, // 已筛选且未撤回的地址
}

impl Book {
    pub fn withdraw(&mut self, id: ConnectionId) {
        self.punch.withdraw(id, None);
        self.leads.retain(|_, lead| {
            lead.reporters.remove(&id);
            if lead.reporters.is_empty() {
                lead.grant.cancel();
                return false;
            }
            true
        });
    }

    /// 返回完成授权、去重和容量裁剪后真正新增的候选数。
    pub fn apply(&mut self, id: ConnectionId, delta: Delta, limit: usize) -> usize {
        let Some(sender) = self.live.get(&id).copied() else {
            return 0;
        };
        let swarm = sender.swarm;
        for addr in delta.dropped {
            self.punch.withdraw(id, Some(addr));
            let key = (swarm, addr);
            if let Some(lead) = self.leads.get_mut(&key) {
                lead.reporters.remove(&id);
                if lead.reporters.is_empty() {
                    lead.grant.cancel();
                    self.leads.remove(&key);
                }
            }
        }
        if delta.added.is_empty() {
            return 0;
        }
        let before = self.leads.len();
        let mut used = self
            .leads
            .values()
            .filter(|r| r.reporters.contains(&id))
            .count();
        // 为其他引荐方保留空间。同一公网 IP 的不同端口不重复占位。
        for addr in delta.added {
            if used >= limit.div_ceil(2).min(50) {
                break;
            }
            if addr == sender.remote
                || Some(addr) == sender.endpoint()
                || self.live.values().any(|c| c.local == addr)
            {
                continue;
            }
            let key = (swarm, addr);
            if !self.leads.contains_key(&key)
                && (self.leads.len() >= limit
                    || !addr.ip().is_loopback()
                        && self
                            .leads
                            .keys()
                            .any(|(s, a)| *s == swarm && a.ip() == addr.ip()))
            {
                continue;
            }
            let lead = self.leads.entry(key).or_insert_with(|| Lead {
                reporters: HashSet::new(),
                grant: CancellationToken::new(),
            });
            if lead.reporters.insert(id) {
                used += 1;
            }
        }
        self.leads.len() - before
    }

    pub fn candidates(&self) -> Vec<(Swarm, SocketAddr, CancellationToken)> {
        let active: HashSet<_> = self
            .live
            .values()
            .flat_map(|c| {
                [c.endpoint(), c.observed()]
                    .into_iter()
                    .flatten()
                    .map(|addr| (c.swarm, addr))
            })
            .collect();
        let mut result: Vec<_> = self
            .leads
            .iter()
            .filter(|(key, _)| !active.contains(key))
            .map(|(&(swarm, address), lead)| (swarm, address, lead.grant.clone()))
            .collect();
        result.sort_unstable_by_key(|(swarm, address, _)| (*swarm == Swarm::V2, *address));
        result
    }

    pub fn outbound(&self, id: ConnectionId, settings: &Settings) -> Option<Outbound> {
        let to = self.live.get(&id)?;
        let extension = to.extension?;
        let mut list = Vec::new();
        for (peer_id, peer) in &self.live {
            if peer.swarm != to.swarm || peer.identity == to.identity {
                continue;
            }
            // 协调时 B 必须能按同一 UDP 映射反查 C，不能改用握手里不同的 TCP 端口。
            let punch = self.punch.supports(peer_id);
            let endpoint = if punch {
                peer.observed()
            } else {
                peer.endpoint()
            };
            let Some(addr) = endpoint else {
                continue;
            };
            if Some(addr) == to.endpoint()
                || addr == to.remote
                || to.is_local(addr, settings)
                || peer.is_local(addr, settings)
                || !reachable(to.remote, addr)
            {
                continue;
            }
            let flags = u8::from(peer.encrypted)
                | (u8::from(peer.utp) << 2)
                | (u8::from(punch) << 3)
                | if peer.incoming { 0 } else { 0x10 };
            list.push((addr, flags));
        }
        Some(Outbound {
            code: extension,
            remote: to.remote,
            items: list,
        })
    }
}
