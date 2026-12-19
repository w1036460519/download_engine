//! IPv4 Mainline DHT。调用方显式绑定监听端口、批准引导地址并驱动公开任务的查找。
//! DHT 节点和可下载的 Peer 使用各自的地址策略。只有后者才能进入 BT 握手。
mod routing;
mod rpc;
mod search;
mod session;
mod store;
#[cfg(test)]
mod tests;
mod wire;
pub use session::{Report, Session};

use super::{MagnetTask, PeerPolicy, Swarm, Task, discovery::Owner};
use crate::{
    Bandwidth, EngineHandle,
    network::{DhtLease, Network, NetworkError},
};
use routing::Table;
use std::{
    collections::{HashMap, HashSet},
    io,
    net::SocketAddrV4,
    num::NonZeroU16,
    sync::{Arc, Mutex, Weak},
};
use store::Tokens;
use tokio::net::UdpSocket;
use tokio_util::sync::CancellationToken;

type Id = [u8; 20];
type Addr = SocketAddrV4;
type Tid = [u8; 8];
type Result<T> = std::result::Result<T, Failure>;

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
struct Contact {
    id: Id,     // DHT 路由标识，不能当作下载握手中的 Peer ID
    addr: Addr, // 需要独立验证的 UDP 端点
}

fn subnet(address: Addr) -> [u8; 3] {
    let [a, b, c, _] = address.ip().octets();
    [a, b, c]
}
fn valid(addr: Addr) -> bool {
    let first = addr.ip().octets()[0];
    addr.port() != 0 && first != 0 && first < 224 && !addr.ip().is_link_local()
}
fn random<const N: usize>() -> Result<[u8; N]> {
    let mut bytes = [0; N];
    getrandom::fill(&mut bytes).map_err(|_| Failure::Random)?;
    Ok(bytes)
}

/// 所有地址必须明确批准。引导表只接收已解析的数字地址，空表允许仅提供入站服务。
#[derive(Clone)]
pub struct Settings {
    pub bootstrap: Vec<SocketAddrV4>, // 至多 64 个初始或上次保存的路由地址
    pub node: PeerPolicy,             // 入站消息、转介和实际发包的地址检查
    pub peer: PeerPolicy,             // 下载候选及对外返回的已登记 Peer 的地址检查
    pub peer_id: [u8; 20],            // 与后续 BT 会话一致的本机标识
    pub port: NonZeroU16,             // 本机对外提供 BT 连接的实际端口
}

/// 失败不包含对端原始报文、IP 或目标摘要。超时不会删除已有的任务或已验证文件。
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum Failure {
    Private,               // 禁止在 DHT 发现或发布私有任务
    Unsupported,           // 任务不含请求的寻址版本
    Invalid,               // 引导参数、引擎归属或本机标识无效
    Busy,                  // 同一任务和寻址版本已有查找会话
    Closed,                // 端口、任务或会话已结束
    NoRoute,               // 引导失败或没有节点响应查找
    Rejected,              // 对端明确拒绝或返回不适用于本次操作的内容
    Timeout,               // 调用截止或查询最终超时
    Cancelled,             // 阶段变化或本次任务被撤销
    Random,                // 系统随机数不可用
    Network(NetworkError), // 连接许可或网络策略拒绝
    Kernel(crate::Error),  // 内核状态变化
    Io(io::ErrorKind),     // 本地套接字或控制队列异常
}

impl std::fmt::Display for Failure {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        write!(f, "DHT 操作失败 {self:?}")
    }
}
impl std::error::Error for Failure {}
impl From<crate::Error> for Failure {
    fn from(e: crate::Error) -> Self {
        Self::Kernel(e)
    }
}
impl From<NetworkError> for Failure {
    fn from(e: NetworkError) -> Self {
        Self::Network(e)
    }
}
impl From<io::Error> for Failure {
    fn from(e: io::Error) -> Self {
        if e.kind() == io::ErrorKind::Interrupted {
            Self::Cancelled
        } else {
            Self::Io(e.kind())
        }
    }
}

struct Core {
    socket: UdpSocket, // 一个引擎内所有事务共享端口
    lease: DhtLease,   // 套接字先于物理名额释放
    net: Network,      // 与任务所属网络及版本核对
    budget: Bandwidth,
    local: Contact,
    settings: Settings,
    table: Mutex<Table>,                              // 临界区内不进行异步操作
    pending: Mutex<HashMap<Tid, rpc::Pending>>,       // 所有任务的有界在途事务
    ingress: rpc::Ingress,                            // 标记接收循环因本地限速停顿的区间
    sessions: Mutex<HashSet<(crate::TaskId, Swarm)>>, // 同一资源只驱动一轮查找
    finished: Finished,                               // 最后一个在途引用退出后通知关闭方
}

struct Finished(CancellationToken);
impl Drop for Finished {
    fn drop(&mut self) {
        self.0.cancel();
    }
}

struct Handle {
    core: Weak<Core>, // 允许网络换代时释放套接字，即使应用仍持有旧句柄
    cancel: CancellationToken,
    done: CancellationToken,
    local: Contact,
}
impl Drop for Handle {
    fn drop(&mut self) {
        self.cancel.cancel();
    }
}

/// 绑定到当前引擎和网络版本的 UDP 节点。克隆共享端口，最后一个句柄释放时结束服务。
#[derive(Clone)]
pub struct Node(Arc<Handle>);

impl Node {
    /// 在指定本机 IPv4 地址启动节点，端口零由系统分配。策略拒绝、重复绑定或额度不足时返回错误。
    /// 仅监听并应答获准请求，查找和发布由 Session::next 触发。换网后需创建新节点。
    pub async fn bind(
        handle: &EngineHandle,
        listen: SocketAddrV4,
        settings: Settings,
    ) -> Result<Self> {
        if settings.bootstrap.len() > 64 || listen.ip().is_multicast() || listen.ip().is_broadcast()
        {
            return Err(Failure::Invalid);
        }
        let lease = handle.dht_lease().await?;
        let socket = UdpSocket::bind(listen).await?;
        let std::net::SocketAddr::V4(addr) = socket.local_addr()? else {
            return Err(Failure::Invalid);
        };
        let local = Contact {
            addr,
            id: random()?,
        };
        let tokens = Tokens::new()?;
        if lease.cancel.is_cancelled() {
            return Err(Failure::Closed);
        }
        let core = Arc::new(Core {
            socket,
            lease,
            local,
            settings,
            net: handle.network(),
            budget: handle.bandwidth(),
            table: Mutex::new(Table::new(local.id)),
            pending: Default::default(),
            ingress: Default::default(),
            sessions: Default::default(),
            finished: Finished(CancellationToken::new()),
        });
        let owner = Handle {
            core: Arc::downgrade(&core),
            cancel: core.lease.cancel.clone(),
            done: core.finished.0.clone(),
            local,
        };
        tokio::spawn(async move {
            core.listen(tokens).await;
            core.lease.cancel.cancel();
        });
        Ok(Self(Arc::new(owner)))
    }

    pub(crate) fn peer_id(&self) -> Result<[u8; 20]> {
        Ok(self.core()?.settings.peer_id)
    }

    fn core(&self) -> Result<Arc<Core>> {
        if self.0.cancel.is_cancelled() {
            return Err(Failure::Closed);
        }
        self.0.core.upgrade().ok_or(Failure::Closed)
    }

    /// 节点实际绑定地址，只用于 DHT，不是对外通告的 BT 端口。
    pub fn local_addr(&self) -> SocketAddrV4 {
        self.0.local.addr
    }

    /// 返回当前网络版本内通过应答验证的新鲜地址，调用方可选择保存为下次引导提示。
    /// 恢复后仍须重新过滤和验证，节点关闭后返回 Closed。
    pub fn contacts(&self) -> Result<Vec<SocketAddrV4>> {
        let core = self.core()?;
        let mut list = core.table.lock().unwrap().snapshot();
        list.retain(|&a| core.allowed(a));
        list.truncate(64);
        Ok(list)
    }

    /// 为已绑定的公开任务创建指定寻址版本的查找会话。私有任务在任何查找前拒绝。
    pub fn session(&self, task: &Task, swarm: Swarm) -> Result<Session> {
        let meta = task.torrent();
        if meta.is_private() {
            return Err(Failure::Private);
        }
        Session::new(
            self.clone(),
            Owner::Task(task.clone()),
            swarm,
            meta.info_hash_v1(),
            meta.info_hash_v2(),
        )
    }

    /// 只有确认可公开发现的磁力任务才能使用此入口。未验证元数据时只查找，不发布。
    pub fn public_magnet(&self, pending: &MagnetTask, swarm: Swarm) -> Result<Session> {
        let m = pending.magnet();
        Session::new(
            self.clone(),
            Owner::Magnet(pending.clone()),
            swarm,
            m.info_hash_v1(),
            m.info_hash_v2(),
        )
    }

    /// 撤销该端口的全部会话并等待监听器和在途查询释放。保留任务与已落盘内容。
    pub async fn shutdown(&self) {
        self.0.cancel.cancel();
        self.0.done.cancelled().await;
    }
}
