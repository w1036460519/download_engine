//! 由调用方驱动的 Tracker 通告。会话绑定单个任务、单个寻址版本及本机 Peer ID。
//! 候选只能通过所属会话使用，不能凭任意地址构造私有来源授权。
mod health;
mod session;
mod udp;
mod wire;
pub(crate) use health::Registry;
pub use health::{Reachability, TrackerStatus, statuses};
pub use session::Session;
pub(super) use wire::{parse_url, tiers, valid};

// 磁链与种子共用的有效、去重站点总数，与拨号并发和候选 Peer 上限无关。
pub(super) const MAX_TRACKERS: usize = 512;

pub use super::discovery::Peer;
use super::{BtError, MagnetTask, Metadata, Swarm, Task, discovery::Owner};
use crate::{
    TaskId,
    controller::SourcePhase,
    http::{self, TargetPolicy},
    network::NetworkError,
};
use std::{collections::BTreeMap, io, net::SocketAddr, num::NonZeroU16, time::Duration};
use tokio::time::Instant;
use tokio_rustls::{TlsConnector, rustls::RootCertStore};
use tokio_util::sync::CancellationToken;

// 私有任务的两个寻址版本必须共用唯一一条 Tracker 授权链。
type Registration = (TaskId, Option<Swarm>);

/// 对端和 Tracker 的访问授权独立。对私有种子应逐个核准所属 Tracker，拒绝公共补源。
#[derive(Clone)]
pub struct Settings {
    pub peer_id: [u8; 20],       // 后续握手必须使用相同本地标识
    pub port: NonZeroU16,        // 本机实际对外公布的监听端口
    pub tracker: TargetPolicy,   // 解析前检查 URL，解析后检查固定目标地址
    pub peer: super::PeerPolicy, // 对地址列表和实际拨号各检查一次
}

/// 同一监听身份可复用的 Tracker 客户端。授权策略和证书信任集在创建时固定。
#[derive(Clone)]
pub struct Client {
    settings: Settings,
    tls: TlsConnector, // 仅协商 HTTP/1.1
}

/// 已经裁剪的通告错误，不含 URL、Tracker ID、原始报文或服务器返回的文本。
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum Failure {
    Untrusted,   // 缺少受信任的 Tracker 或地址
    Unsupported, // 种子没有请求的寻址版本
    Busy,        // 已存在同任务会话或控制消息排队已满
    Closed,      // 会话已结束
    Timeout,     // 这次调用或单次远端响应超时
    Cancelled,   // 控制器撤销或网络换代
    Malformed,   // 无效报文或超过资源限制
    Rejected,    // 远端拒绝、HTTP 状态异常或重定向
    Random,      // 操作系统随机数不可用
    Tls,         // 无效信任集
    Io(io::ErrorKind),
    Network(NetworkError),
    Kernel(crate::Error),
}
impl std::fmt::Display for Failure {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        write!(f, "Tracker 通告失败 {self:?}")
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
        match e.kind() {
            io::ErrorKind::WouldBlock => Self::Busy,
            io::ErrorKind::Interrupted => Self::Cancelled,
            io::ErrorKind::TimedOut => Self::Timeout,
            kind => Self::Io(kind),
        }
    }
}
type Result<T> = std::result::Result<T, Failure>;

/// 通告事件，数值同时是 BEP 15 的编码。
#[repr(u32)]
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum Event {
    Regular = 0,   // 到期重询
    Completed = 1, // 本次会话期间已获取全部文件
    Started = 2,   // 当前站点第一次通告
    Stopped = 3,   // 不再请求来源
}

/// 成功通告的结果。对端数量可以为零。停止后不再返回候选。
pub struct Report {
    pub event: Event,          // 本次确认的事件
    pub peers: Vec<Peer>,      // 已筛除自身、重复和未授权地址的候选
    pub next: Option<Instant>, // 正常重询时间，完成和停止可以提前
}

struct Announce {
    hash: [u8; 20], // 仅在网络寻址处截断 v2
    peer_id: [u8; 20],
    port: u16,
    key: u32, // 整个会话保持不变
    event: Event,
    left: u64,
    down: u64,
    up: u64,
}
struct Reply {
    delay: Duration,
    id: Option<Vec<u8>>, // 只向发放该 ID 的 Tracker 回送
    peers: BTreeMap<SocketAddr, Option<[u8; 20]>>,
}

fn random() -> Result<u32> {
    getrandom::u32().map_err(|_| Failure::Random)
}

impl Client {
    pub(crate) fn peer_id(&self) -> [u8; 20] {
        self.settings.peer_id
    }

    /// 使用 WebPKI 根证书创建客户端。禁止 HTTPS 降级和自动重定向。
    pub fn new(settings: Settings) -> Result<Self> {
        Self::with_roots(
            settings,
            webpki_roots::TLS_SERVER_ROOTS.iter().cloned().collect(),
        )
    }

    /// 使用指定的 DER 根证书替换默认信任集，仍校验证书链与主机名。
    pub fn with_trusted_roots(settings: Settings, certificates: Vec<Vec<u8>>) -> Result<Self> {
        let mut roots = RootCertStore::empty();
        for der in certificates {
            roots.add(der.into()).map_err(|_| Failure::Tls)?;
        }
        Self::with_roots(settings, roots)
    }

    fn with_roots(settings: Settings, roots: RootCertStore) -> Result<Self> {
        Ok(Self {
            settings,
            tls: http::connector(roots, false).map_err(|_| Failure::Tls)?,
        })
    }

    /// 从种子内的分组创建会话。无获准的 Tracker 时拒绝，私有任务不会引入外部列表。
    pub fn session(&self, task: &Task, swarm: Swarm) -> Result<Session> {
        let meta = task.torrent();
        Session::new(
            self.clone(),
            Owner::Task(task.clone()),
            swarm,
            meta.info_hash_v1(),
            meta.info_hash_v2(),
            meta.trackers().to_vec(),
        )
    }

    /// 仅用于调用方确认可公开发现的磁力地址。未知隐私时不应调用，严格私有模式需先提供可信种子。
    pub fn public_magnet(&self, task: &MagnetTask, swarm: Swarm) -> Result<Session> {
        let m = task.magnet();
        Session::new(
            self.clone(),
            Owner::Magnet(task.clone()),
            swarm,
            m.info_hash_v1(),
            m.info_hash_v2(),
            m.trackers().iter().cloned().map(|url| vec![url]).collect(),
        )
    }
}
