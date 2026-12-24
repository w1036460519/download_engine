//! 任务显式选择参与 Server 查源和文件发布。Server 返回的候选不进入手工地址簿。
use super::{Catalog, Client, PeerCrypt, catalog::Index};
use crate::{
    Error, TaskId,
    ed2k::{Candidate, Config, Ed2kError, Hash, Result, Task, sources::Route},
    network::NetworkError,
};
use std::{
    net::{SocketAddr, SocketAddrV4},
    sync::Arc,
};
use tokio::time::Instant;
use tokio_util::sync::CancellationToken;

pub use crate::ed2k::{PeerPolicy, Publication};

/// 一条未经身份验证的 Server 来源。Low ID 必须通过同一 Server 的回调路径处理。
#[derive(Clone, Copy, Debug, Eq, PartialEq, Hash)]
pub enum Endpoint {
    Direct(SocketAddrV4), // High ID 对应的 TCP 目标
    LowId {
        server: SocketAddrV4, // 分配此 ID 的实际服务器
        id: u32,              // 不可解释为 IPv4 地址
        port: u16,            // 对方声明端口
    },
}

#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub(super) struct Source {
    pub endpoint: Endpoint,
    pub user: Option<Hash>,
    pub options: Option<u8>,
}

/// 来源绑定当前连接和任务授权，不能通过地址自行构造。
#[derive(Clone)]
pub struct Peer {
    source: Source,
    generation: u64,
    grant: Arc<()>,
}

impl Peer {
    /// 返回供界面展示和路径选择的来源提示。地址本身不包含授权。
    pub fn endpoint(&self) -> Endpoint {
        self.source.endpoint
    }

    /// 扩展来源携带的未认证用户，建立连接时仍要核对 Hello。
    pub fn user_hash(&self) -> Option<Hash> {
        self.source.user
    }

    /// 扩展来源声明的支持、请求、强制位。普通来源没有此字段。
    pub fn crypt_options(&self) -> Option<u8> {
        self.source.options
    }
}

/// 当前任务在共享 Server 上的瞬时状态。断线后不再返回上一代的结果。
pub struct Report {
    pub generation: Option<u64>,        // 未登录时为空
    pub querying: bool,                 // 有效查询正在等候一次应答
    pub answered: Option<Instant>,      // 有效回复的到达时间，空来源列表也算回复
    pub peers: Vec<Peer>,               // 有界、去重、经当前策略筛选
    pub published: Option<Publication>, // 当前仍授权且已送出的发布
    pub unsupported_size: bool,         // Server 不支持大文件
}

/// 每个任务实例限一个登记。丢弃时撤销本任务的后续查源、发布和候选拨号。
#[must_use]
pub struct Tracking {
    state: tokio::sync::watch::Receiver<super::State>, // 只读登录状态，不延长连接寿命
    pub(super) catalog: Arc<Catalog>,
    pub(super) task: Task,
    pub(super) allow: PeerPolicy,
    pub(super) cancel: CancellationToken,
}

impl Client {
    /// 显式授权向当前客户端选定的 Server 发送任务的哈希和大小。允许分享时还发送链接文件名。
    /// Peer 策略与服务器地址策略独立。跨引擎、重复登记或同哈希大小冲突返回 Conflict。
    /// 返回值须保留到停止查源和发布为止，已发送的索引信息无法保证从远端删除。
    pub async fn track(&self, task: &Task, allow: PeerPolicy) -> Result<Tracking> {
        if !self.network.same(&task.h.network()) {
            return Err(Error::Conflict.into());
        }
        if self.stop.0.is_cancelled() {
            return Err(Ed2kError::Cancelled);
        }
        self.catalog.add(task)?;
        let tracking = Tracking {
            state: self.state.clone(),
            catalog: self.catalog.clone(),
            task: task.clone(),
            allow,
            cancel: self.stop.0.clone(),
        };
        task.h.ed2k_task(task.id).await?;
        if tracking.cancel.is_cancelled() {
            return Err(Ed2kError::Cancelled);
        }
        Ok(tracking)
    }
}

impl Drop for Tracking {
    fn drop(&mut self) {
        self.catalog.remove(&self.task);
    }
}

impl Tracking {
    pub(crate) fn server_state(&self) -> super::State {
        if self.cancel.is_cancelled() || self.state.has_changed().is_err() {
            super::State::Closed
        } else {
            *self.state.borrow()
        }
    }

    pub(crate) fn changes(&self) -> tokio::sync::watch::Receiver<()> {
        self.catalog.changed.subscribe()
    }

    /// 返回一次快照，策略在锁外调用。客户端已撤销时返回 Cancelled。
    pub fn report(&self) -> Result<Report> {
        if self.cancel.is_cancelled() {
            return Err(Ed2kError::Cancelled);
        }
        let index = self.catalog.index.lock().unwrap();
        let hash = self.task.file.hash;
        let group = index.files.get(&hash).ok_or(Error::Missing)?;
        let member = group
            .members
            .iter()
            .find(|m| m.id == self.task.id)
            .ok_or(Error::Missing)?;
        let mut report = Report {
            generation: index.session.map(|s| s.generation),
            querying: member.query.is_some()
                && index
                    .pending
                    .get(&hash)
                    .is_some_and(|p| group.accepts(p) && p.until > Instant::now()),
            answered: None,
            peers: Vec::new(),
            published: member
                .share
                .filter(|_| group.published)
                .and_then(|_| group.offer.as_ref().map(|o| o.kind)),
            unsupported_size: index.session.is_some_and(|s| !s.supports(group.size)),
        };
        if let (Some(session), Some(grant), Some((at, peers))) =
            (index.session, &member.query, &group.answer)
        {
            report.answered = Some(*at);
            report.peers = peers
                .iter()
                .map(|&source| Peer {
                    generation: session.generation,
                    source,
                    grant: grant.clone(),
                })
                .collect();
        }
        drop(index);
        report.peers.retain(|p| match p.endpoint() {
            Endpoint::Direct(addr) => (self.allow)(addr),
            Endpoint::LowId { .. } => true,
        });
        Ok(report)
    }

    /// 通过现有 ED2K 传输驱动下载。过期或越权候选拒绝拨号，Low ID 请使用 callback，直接连接返回 Capability。
    /// 本机身份须与登录一致。截止时间覆盖整个传输，返回或丢弃 future 即回收连接。
    pub async fn connect(&self, peer: &Peer, config: Config, deadline: Instant) -> Result<()> {
        self.candidate(&self.task, peer, config)?
            .connect(deadline)
            .await
    }

    pub(super) fn identity(&self, config: Config) -> Result<()> {
        if config.user_hash != self.catalog.user
            || config.port != self.catalog.port
            || (matches!(
                self.catalog.peer_crypt,
                PeerCrypt::Required | PeerCrypt::Disabled
            ) && config.crypt != self.catalog.peer_crypt)
        {
            return Err(Error::Conflict.into());
        }
        if config.idle_timeout.is_zero()
            || Instant::now().checked_add(config.idle_timeout).is_none()
        {
            return Err(Error::InvalidInput.into());
        }
        Ok(())
    }

    pub(in crate::ed2k) fn candidate(
        &self,
        task: &Task,
        peer: &Peer,
        config: Config,
    ) -> Result<Candidate> {
        if !task.same(&self.task) {
            return Err(Error::Conflict.into());
        }
        let Endpoint::Direct(address) = peer.endpoint() else {
            return Err(Ed2kError::Capability);
        };
        self.identity(config)?;
        let approval = Approval {
            catalog: self.catalog.clone(),
            id: self.task.id,
            hash: self.task.file.hash,
            allow: self.allow.clone(),
            cancel: self.cancel.clone(),
            peer: peer.clone(),
        };
        if !approval.valid(address.into()) {
            return Err(NetworkError::Policy.into());
        }
        Ok(Candidate::new(
            task,
            address,
            config,
            Route::Server(approval),
        ))
    }
}

// 调度等待期间可能暂停、换网或重登。实际拨号前重新核对任务、地址及授权。
pub(in crate::ed2k) struct Approval {
    catalog: Arc<Catalog>,
    id: TaskId,
    hash: Hash,
    allow: PeerPolicy,
    cancel: CancellationToken,
    peer: Peer,
}

impl Approval {
    pub(in crate::ed2k) fn user(&self) -> Option<Hash> {
        self.peer.user_hash()
    }

    pub(in crate::ed2k) fn options(&self) -> Option<u8> {
        self.peer.crypt_options()
    }

    pub(in crate::ed2k) fn valid(&self, address: SocketAddr) -> bool {
        let SocketAddr::V4(addr) = address else {
            return false;
        };
        if self.peer.endpoint() != Endpoint::Direct(addr)
            || self.cancel.is_cancelled()
            || !(self.allow)(addr)
        {
            return false;
        }
        let index = self.catalog.index.lock().unwrap();
        self.peer.authorized(&index, self.hash, self.id)
    }
}

impl Peer {
    pub(super) fn authorized(&self, index: &Index, hash: Hash, task: TaskId) -> bool {
        if !index
            .session
            .is_some_and(|s| s.generation == self.generation)
        {
            return false;
        }
        let Some(group) = index.files.get(&hash) else {
            return false;
        };
        group.members.iter().any(|m| {
            m.id == task
                && m.query
                    .as_ref()
                    .is_some_and(|grant| Arc::ptr_eq(grant, &self.grant))
        }) && group
            .answer
            .as_ref()
            .is_some_and(|(_, peers)| peers.contains(&self.source))
    }
}
