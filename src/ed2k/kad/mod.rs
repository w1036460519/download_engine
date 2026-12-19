//! Kad2 节点引导、路由和显式迭代查找。UDP 节点地址不授予任何文件读取、发布或 Peer 连接权限。
mod buddy;
mod invitation;
pub(super) use invitation::Reply;
pub use invitation::{CallbackListener, CallbackOffer};
mod callback;
pub use callback::Callback;
mod envelope;
mod files;
mod index;
mod probe;
pub(super) use files::Approval;
pub use files::{Action, Peer, PeerPolicy, SourceReport, Tracking};
pub use index::IndexService;
pub use probe::{Observation, Reachability, Status};
mod routing;
mod rpc;
mod search;
mod wire;

use super::{Ed2kError, Result};
use crate::{
    Bandwidth, EngineHandle, Error,
    network::{KadLease, Network},
};
use routing::Table;
use std::{
    collections::{HashMap, HashSet},
    net::{SocketAddr, SocketAddrV4},
    num::NonZeroU16,
    sync::{Arc, Mutex, Weak},
};
use tokio::{
    net::UdpSocket,
    time::{Instant, timeout_at},
};
use tokio_util::sync::CancellationToken;

type Addr = SocketAddrV4;
type Id = [u8; 16];
const VERSION: u8 = 5; // 版本 6 还要求直接回调等能力，完整支持前保守声明
const MAX_LOOKUPS: usize = 4;

/// 节点 ID 以通常的十六进制显示顺序传入，独立于 ED2K 用户哈希和文件哈希。
#[derive(Clone)]
pub struct Settings {
    pub id: [u8; 16],                 // 由调用方生成并保存的非零本机 Kad ID
    pub tcp_port: NonZeroU16,         // 本机对外声明的 ED2K TCP 端口
    pub bootstrap: Vec<SocketAddrV4>, // 最多 64 个已解析的引导地址，允许为空
    pub allow: PeerPolicy,            // 同步检查 Kad UDP、转介和主动探测的 TCP 地址，不可阻塞
}

/// 成功完成直接往返的路由联系信息。TCP 端口和版本仍属对方声明，不能作为可信身份。
#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub struct Contact {
    pub id: [u8; 16],          // 规范化的 128 位节点 ID
    pub address: SocketAddrV4, // 实际应答的 UDP 地址
    pub tcp_port: u16,         // 对端或转介声明的 TCP 端口，未建立 TCP 验证
    pub version: u8,           // Kad2 协议版本
}

/// 本次查找的结果。超时和本地撤销不会返回部分候选。
#[derive(Clone, Debug)]
pub struct Report {
    pub closest: Vec<Contact>, // 按目标 XOR 距离排列的至多十个直接应答节点
    pub requests: usize,       // 实际成功发出的数据报数，含引导和校验
    pub timeouts: usize,       // 未按时收到匹配应答的请求数
}

use super::sources::valid;

struct Core {
    socket: UdpSocket, // 先释放套接字，再归还端口额度
    lease: Arc<KadLease>,
    network: Network,
    budget: Bandwidth,
    local: Contact,
    settings: Settings,
    probes: probe::Probes,   // 独立记录 TCP 与 UDP 入站证据
    crypto: envelope::Codec, // 仅当前端口使用的校验材料和端点缓存
    table: Mutex<Table>,
    index: Mutex<Weak<index::Store>>, // 显式启用，服务句柄退出后停止
    files: Mutex<files::Files>,       // 本机文件的身份和重询时间

    callbacks: Arc<Mutex<callback::Book>>,
    invitations: Mutex<invitation::Inbox>,
    pending: Mutex<HashMap<Addr, rpc::Pending>>,
    lookups: Mutex<HashSet<Id>>, // 同一目标只保留一轮查找
    ingress: crate::network::udp::Ingress,
}

impl Core {
    fn allowed(&self, addr: Addr) -> bool {
        valid(addr) && addr != self.local.address && (self.settings.allow)(addr)
    }
}

struct Handle {
    core: Weak<Core>, // 即使仍持有旧句柄，换网后也应释放套接字
    close: CancellationToken,
    done: CancellationToken,
    local: Contact,
}

impl Drop for Handle {
    fn drop(&mut self) {
        self.close.cancel();
    }
}

/// 每个引擎一个 IPv4 Kad2 节点。克隆共用端口和路由表，最后一个句柄释放时停止。
#[derive(Clone)]
pub struct Node(Arc<Handle>);

struct Lookup {
    core: Arc<Core>,
    target: Id,
}

impl Lookup {
    fn start(core: Arc<Core>, target: Id) -> Result<Self> {
        let mut lookups = core.lookups.lock().unwrap();
        if lookups.len() >= MAX_LOOKUPS || !lookups.insert(target) {
            return Err(Error::Busy.into());
        }
        drop(lookups);
        Ok(Self { core, target })
    }
}

// 公网仅在文件附近查源和存储。局域网小规模组网无需达到公网的节点密度。
fn eligible(local: Id, target: Id, addr: Addr) -> bool {
    target != [0; 16]
        && (addr.ip().is_private()
            || addr.ip().is_loopback()
            || (routing::distance(local, target) >> 96) <= 16_777_216)
}

impl Drop for Lookup {
    fn drop(&mut self) {
        self.core.lookups.lock().unwrap().remove(&self.target);
    }
}

impl Settings {
    pub(crate) fn validate(&self, listen: SocketAddrV4) -> Result<()> {
        if self.id == [0; 16]
            || self.bootstrap.len() > 64
            || self.bootstrap.iter().any(|&addr| !valid(addr))
            || listen.ip().is_multicast()
            || listen.ip().is_broadcast()
            || listen.port() == 53
        {
            return Err(Error::InvalidInput.into());
        }
        Ok(())
    }
}

impl Node {
    pub(crate) fn is_closed(&self) -> bool {
        self.0.close.is_cancelled()
    }

    /// 在指定地址启动监听，端口零由系统分配。重复绑定、协议暂停、离线或强制代理时拒绝。
    /// 启动不会自动联系引导服务器，须显式调用 bootstrap 或 lookup。
    pub async fn bind(
        handle: &EngineHandle,
        listen: SocketAddrV4,
        mut settings: Settings,
    ) -> Result<Self> {
        settings.validate(listen)?;
        let mut unique = HashSet::new();
        settings.bootstrap.retain(|&addr| unique.insert(addr));
        let lease = handle.kad_lease().await?;
        let socket = UdpSocket::bind(listen).await?;
        let SocketAddr::V4(address) = socket.local_addr()? else {
            return Err(Error::InvalidInput.into());
        };
        let lease = lease.activate()?;
        let local = Contact {
            address,
            id: settings.id,
            tcp_port: settings.tcp_port.get(),
            version: VERSION,
        };
        let core = Arc::new(Core {
            probes: Default::default(),
            crypto: envelope::Codec::new(settings.id)?,
            socket,
            lease,
            network: handle.network(),
            budget: handle.bandwidth(),
            local,
            settings,
            table: Mutex::new(Table::new(local.id)),
            index: Mutex::default(),
            files: Mutex::default(),
            callbacks: Arc::default(),
            invitations: Mutex::default(),
            pending: Mutex::default(),
            lookups: Mutex::default(),
            ingress: crate::network::udp::Ingress::default(),
        });
        let owner = Handle {
            core: Arc::downgrade(&core),
            local,
            close: core.lease.close.clone(),
            done: core.lease.done.clone(),
        };
        tokio::spawn(async move {
            core.listen().await;
            core.lease.close.cancel();
        });
        Ok(Self(Arc::new(owner)))
    }

    fn core(&self) -> Result<Arc<Core>> {
        if self.0.close.is_cancelled() {
            return Err(Ed2kError::Cancelled);
        }
        self.0.core.upgrade().ok_or(Ed2kError::Cancelled)
    }

    /// 返回实际绑定的 UDP 地址。不能用它推断公网可达性。
    pub fn local_addr(&self) -> SocketAddrV4 {
        self.0.local.address
    }

    /// 返回通过当前地址策略的有效节点快照，关闭后返回 Cancelled。重新引导时仍需验证。
    pub fn contacts(&self) -> Result<Vec<Contact>> {
        let core = self.core()?;
        let mut result = core.table.lock().unwrap().nearest(core.local.id);
        result.retain(|n| core.allowed(n.address));
        Ok(result)
    }

    /// 从已知路由或经批准的引导地址查找自身附近的节点。没有可用应答时返回 NoRoute。
    pub async fn bootstrap(&self, deadline: Instant) -> Result<Report> {
        self.lookup(self.0.local.id, deadline).await
    }

    /// 按非零 Kad 目标 ID 迭代查找，截止时间覆盖本地排队和所有往返。并发超限或同目标重复返回 Busy。
    /// 丢弃 future 会取消本轮。结果仅是路由节点，不可直接当作文件来源。
    pub async fn lookup(&self, target: [u8; 16], deadline: Instant) -> Result<Report> {
        if target == [0; 16] {
            return Err(Error::InvalidInput.into());
        }
        if deadline <= Instant::now() {
            return Err(Ed2kError::Timeout);
        }
        let core = self.core()?;
        let round = core.lease.round()?;
        let lookup = Lookup::start(core, target)?;
        let stop = round.cancel.child_token();
        let _guard = stop.clone().drop_guard();
        tokio::spawn(async move {
            tokio::select! {
                biased;
                _ = stop.cancelled() => Err(Ed2kError::Cancelled),
                result = timeout_at(deadline, lookup.run(&round)) => result.map_err(|_| Ed2kError::Timeout)?,
            }
        }).await.map_err(|_| Ed2kError::Cancelled)?
    }

    /// 停止该端口上所有克隆的服务与查找，等待网络额度和套接字释放。可重复调用。
    pub async fn shutdown(&self) {
        self.0.close.cancel();
        self.0.done.cancelled().await;
    }
}
