//! 同任务、同端点只发起一次直连。来源各自持有可撤销的授权，地址相同不等于身份相同。
use super::{Config, Ed2kError, Result, Task, kad, server, sx};
use crate::{Protocol, network::NetworkError};
use std::{
    collections::BTreeMap,
    net::{SocketAddr, SocketAddrV4},
};
use tokio::time::Instant;

/// 当前仍允许使用的来源渠道。Low ID 的服务器上下文由原登记保留。
#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub enum Origin {
    Explicit, // 应用单独授权的 TCP 地址
    Server,   // 当前服务器的直接应答
    Kad,      // 文件索引返回的用户和地址
    Exchange, // 同文件 TCP 来源引荐
}

pub(super) enum Route {
    Explicit(super::PeerPolicy, u64, crate::network::Network),
    Server(server::Approval),
    Kad(kad::Approval),
    Exchange(sx::Approval),
}

impl Route {
    fn origin(&self) -> Origin {
        match self {
            Self::Explicit(..) => Origin::Explicit,
            Self::Server(_) => Origin::Server,
            Self::Kad(_) => Origin::Kad,
            Self::Exchange(_) => Origin::Exchange,
        }
    }
    fn user(&self) -> Option<super::Hash> {
        match self {
            Self::Explicit(..) => None,
            Self::Server(a) => a.user(),
            Self::Kad(a) => Some(a.user()),
            Self::Exchange(a) => a.user(),
        }
    }
    pub(super) fn options(&self) -> Option<u8> {
        match self {
            Self::Explicit(..) => None,
            Self::Server(a) => a.options(),
            Self::Kad(a) => Some(a.options()),
            Self::Exchange(a) => Some(a.options()),
        }
    }
    // 同端点的强制选项不能被先到的普通来源遮住。优先选择能独立完成混淆的授权。
    fn priority(&self, config: Config) -> u8 {
        if self.options().is_some_and(|flags| flags & 4 != 0) {
            0
        } else if matches!(
            config
                .crypt
                .outbound(self.user().or(config.expected_user), self.options()),
            Ok(Some(_))
        ) {
            1
        } else {
            2
        }
    }
    pub(super) fn valid(&self, address: SocketAddr) -> bool {
        match self {
            Self::Explicit(allow, epoch, network) => {
                network.epoch() == *epoch && matches!(address, SocketAddr::V4(a) if allow(a))
            }
            Self::Server(a) => a.valid(address),
            Self::Kad(a) => a.valid(address),
            Self::Exchange(a) => a.valid(address),
        }
    }
}

/// 同一任务上的直连候选。只持有任务和授权，不预占拨号、排队或正文额度。
#[must_use]
pub struct Candidate {
    task: Task,            // 绑定原任务实例，不能转交给其他文件
    address: SocketAddrV4, // 未验证的连接目标
    config: Config,        // 之后的 Hello 仍须核对预期用户
    routes: Vec<Route>,    // 各渠道的撤权相互独立
}

impl Candidate {
    pub(super) fn new(task: &Task, address: SocketAddrV4, config: Config, route: Route) -> Self {
        Self {
            task: task.clone(),
            address,
            config,
            routes: vec![route],
        }
    }

    /// 仅返回候选的目标地址。地址本身不代表授权。
    pub fn address(&self) -> SocketAddrV4 {
        self.address
    }

    /// 重新检查各个渠道的有效性。全部撤销后返回空列表。
    pub fn origins(&self) -> Vec<Origin> {
        self.routes
            .iter()
            .filter(|a| a.valid(self.address.into()))
            .map(Route::origin)
            .collect()
    }

    /// 消费候选，显式拨号并驱动至 deadline。授权失效返回 Policy，未到重询时间返回 RetryAt。
    /// 完成或撤销 future 后释放连接。此调用不会自动转拨其他地址。
    pub async fn connect(self, deadline: Instant) -> Result<()> {
        self.scheduled(deadline.into()).await
    }
    pub(crate) async fn scheduled(self, budget: super::timing::Budget<'_>) -> Result<()> {
        let addr = self.address.into();
        // 选定之后，用户、选项、有效期和地址策略始终归属同一条来源。撤销则终止这次连接。
        let mut config = self.config;
        let route = self
            .routes
            .into_iter()
            .filter(|r| r.valid(addr))
            .min_by_key(|r| r.priority(config))
            .ok_or(NetworkError::Policy)?;
        if let Some(user) = route.user() {
            if config
                .expected_user
                .is_some_and(|expected| expected != user)
            {
                return Err(Ed2kError::Handshake);
            }
            config.expected_user = Some(user);
        }
        self.task
            .drive(addr, None, config, budget, Some(route))
            .await
    }
}

impl Task {
    pub(crate) fn explicit(
        &self,
        address: SocketAddrV4,
        config: Config,
        allow: super::PeerPolicy,
        epoch: u64,
    ) -> Candidate {
        Candidate::new(
            self,
            address,
            config,
            Route::Explicit(allow, epoch, self.h.network()),
        )
    }

    /// 合并本任务的直连来源。server 和 kad 可独立省略，SX 只在显式启用后参与。
    /// config 绑定本机身份与端口。返回有界快照，不自动拨号。跨任务登记或身份不匹配返回 Conflict。
    pub fn candidates(
        &self,
        config: Config,
        server: Option<&server::Tracking>,
        kad: Option<(&kad::Tracking, &kad::SourceReport)>,
    ) -> Result<Vec<Candidate>> {
        let (_, limit) = self.h.network().peer_candidates(Protocol::Ed2k)?;
        let mut all: BTreeMap<SocketAddrV4, Candidate> = BTreeMap::new();
        let mut add = |item: Result<Candidate>| -> Result<()> {
            let next = match item {
                Ok(next) => next,
                Err(Ed2kError::Network(NetworkError::Policy) | Ed2kError::Capability) => {
                    return Ok(());
                }
                Err(e) => return Err(e),
            };
            if let Some(old) = all.get_mut(&next.address) {
                // 混淆条件相同时按渠道顺序选择。各来源的用户声明只在该来源仍有授权时生效。
                for r in next.routes {
                    if !old.routes.iter().any(|v| v.origin() == r.origin()) {
                        old.routes.push(r);
                    }
                }
            } else if all.len() < limit {
                all.insert(next.address, next);
            }
            Ok(())
        };
        if let Some((tracking, report)) = kad {
            for peer in &report.peers {
                if config.expected_user.is_some_and(|u| u != peer.user_hash()) {
                    continue;
                }
                add(tracking.candidate(self, peer, config))?;
            }
        }
        if let Some(server) = server {
            for peer in server.report()?.peers {
                if config
                    .expected_user
                    .zip(peer.user_hash())
                    .is_some_and(|(a, b)| a != b)
                {
                    continue;
                }
                add(server.candidate(self, &peer, config))?;
            }
        }
        for candidate in self.exchange().candidates(self, config)? {
            add(Ok(candidate))?;
        }
        Ok(all.into_values().collect())
    }
}

// 对外部节点指定的 IPv4 直连地址统一做基本检查，具体任务仍须运行自己的策略。
pub(crate) fn valid(addr: SocketAddrV4) -> bool {
    !matches!(addr.port(), 0 | 53)
        && (1..224).contains(&addr.ip().octets()[0])
        && !addr.ip().is_link_local()
}
