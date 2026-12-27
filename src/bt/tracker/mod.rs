//! 由调用方驱动的 Tracker 通告。会话绑定单个任务、单个寻址版本及本机 Peer ID。
//! 候选只能通过所属会话使用，不能凭任意地址构造私有来源授权。
//! 从 `Client` 创建 `Session`，再循环调用 `Session::next` 获取候选。
//! `session` 负责选站和调度，`scheduler` 执行单站请求，`health` 管理配置、统计和恢复。
//! `wire` 校验地址并处理 HTTP 报文及共享的回复解析，`udp` 负责 UDP 交换。
pub use super::resume::TrackerAnnounce;
mod health;
mod scheduler;
mod session;
mod udp;
mod wire;
pub use health::UpdateResult;
pub(crate) use health::{Plan, Registry, saved_announce, task_endpoints, task_statuses};
pub use health::{Reachability, TrackerStatus, statuses};
pub use session::Session;
pub(super) use wire::{parse_url, tiers, valid};

/// 磁链和种子共用的去重地址上限，独立于并发请求数和单次回复的候选数。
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

/// 公开任务按寻址版本登记。私有任务用 `None` 让两个版本共用唯一授权链。
type Registration = (TaskId, Option<Swarm>);

/// 对端和 Tracker 的访问授权独立。对私有种子应逐个核准所属 Tracker，拒绝公共补源。
#[derive(Clone)]
pub struct Settings {
    /// 后续握手必须使用相同本地标识。
    pub peer_id: [u8; 20],
    /// 本机实际对外公布的监听端口。
    pub port: NonZeroU16,
    /// 解析前检查 URL，解析后检查固定目标地址。
    pub tracker: TargetPolicy,
    /// 对地址列表和实际拨号各检查一次。
    pub peer: super::PeerPolicy,
}

/// 同一监听身份可复用的 Tracker 客户端。授权策略和证书信任集在创建时固定。
#[derive(Clone)]
pub struct Client {
    /// 客户端固定的本机身份和两类访问策略。
    settings: Settings,
    /// HTTPS 连接器，只协商 HTTP/1.1。
    tls: TlsConnector,
}

/// 已经裁剪的通告错误，不含 URL、Tracker ID、原始报文或服务器返回的文本。
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum Failure {
    /// 缺少受信任的 Tracker 或地址。
    Untrusted,
    /// 种子没有请求的寻址版本。
    Unsupported,
    /// 已存在同任务会话或控制消息排队已满。
    Busy,
    /// 会话已结束。
    Closed,
    /// 这次调用或单次远端响应超时。
    Timeout,
    /// 控制器撤销或网络换代。
    Cancelled,
    /// 无效报文或超过资源限制。
    Malformed,
    /// 远端拒绝、HTTP 状态异常或重定向。
    Rejected,
    /// 操作系统随机数不可用。
    Random,
    /// 无效信任集。
    Tls,
    /// 保留 I/O 错误类别，丢弃可能包含地址的原始错误文本。
    Io(io::ErrorKind),
    /// 网络层拒绝请求，例如拨号额度已用尽。
    Network(NetworkError),
    /// 内核操作失败，保留具体错误供调用方处理。
    Kernel(crate::Error),
}
impl std::fmt::Display for Failure {
    /// 仅输出分类后的错误，避免暴露请求参数和远端响应。
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        write!(f, "Tracker 通告失败 {self:?}")
    }
}
impl std::error::Error for Failure {}
impl From<crate::Error> for Failure {
    /// 保留内核错误，以便调度器区分本地故障与站点失败。
    fn from(e: crate::Error) -> Self {
        Self::Kernel(e)
    }
}
impl From<NetworkError> for Failure {
    /// 保留网络层错误，供会话识别容量限制等可重试情况。
    fn from(e: NetworkError) -> Self {
        Self::Network(e)
    }
}
impl From<io::Error> for Failure {
    /// 单独识别本地繁忙、取消和超时，避免它们都被归为不可达。
    fn from(e: io::Error) -> Self {
        match e.kind() {
            io::ErrorKind::WouldBlock => Self::Busy,
            io::ErrorKind::Interrupted => Self::Cancelled,
            io::ErrorKind::TimedOut => Self::Timeout,
            kind => Self::Io(kind),
        }
    }
}
/// 通告流程统一使用脱敏后的错误类型。
type Result<T> = std::result::Result<T, Failure>;

/// 通告事件，数值同时是 BEP 15 的编码。
#[repr(u32)]
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum Event {
    /// 到期重询。
    Regular = 0,
    /// 本次会话期间已获取全部文件。
    Completed = 1,
    /// 当前站点第一次通告。
    Started = 2,
    /// 不再请求来源。
    Stopped = 3,
}

/// 成功通告的结果。对端数量可以为零。停止后不再返回候选。
pub struct Report {
    /// 本次确认的事件。
    pub event: Event,
    /// 本次回复中已筛除自身、重复和未授权地址的候选。
    pub peers: Vec<Peer>,
    /// 会话仍可推进时给出的时间提示，存在其他在途请求时可立即继续。None 表示会话结束。
    pub next: Option<Instant>,
}

/// HTTP(S) 和 UDP 共用的通告参数。正文计数与 Tracker 套接字统计分别维护。
struct Announce {
    /// 网络寻址用的 20 字节哈希。v2 只在构造寻址值时截取前 20 字节。
    hash: [u8; 20],
    /// 与后续 Peer 握手一致的本机标识。
    peer_id: [u8; 20],
    /// 向 Tracker 公布的本机端口。
    port: u16,
    /// 客户端生成的会话键，各站共用，区别于服务端签发的 Tracker ID。
    key: u32,
    /// 决定 HTTP 的 event 参数和 UDP 的事件编码。
    event: Event,
    /// 全种子缺失的真实字节数，选中文件全部下载完毕时仍可能非零。
    left: u64,
    /// 任务累计下载的正文字节数，不含 Tracker 通信。
    down: u64,
    /// 任务累计上传的正文字节数，不含 Tracker 通信。
    up: u64,
}
/// BEP 31 失败回复给出的重试要求，仅对当前站点和寻址版本生效。
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
enum Retry {
    /// 等待指定分钟数。
    Minutes(u64),
    /// 当前会话不再向该站点发起此查询。
    Never,
}

/// 携带重试要求的拒绝仍按 Failure::Rejected 对外报告。
enum Response {
    Accepted(Reply),
    Rejected(Retry),
}

/// 协议解析后的单站回复。候选还需经过本机地址策略和来源数量限制。
struct Reply {
    /// 站点返回的原始秒数，实际调度时再应用最小间隔和本地上下限。
    interval: u64,
    /// HTTP(S) 可附带最小间隔，UDP 没有此字段。
    min_interval: Option<u64>,
    /// 站点报告的完整和未完成节点数。缺失与明确返回 0 含义不同。
    seeders: Option<u32>,
    leechers: Option<u32>,
    /// 可选的 Tracker ID，仅回送给签发它的站点。
    id: Option<Vec<u8>>,
    /// 按端点去重的候选。紧凑格式不携带 Peer ID。
    peers: BTreeMap<SocketAddr, Option<[u8; 20]>>,
}

/// 从系统随机源取值，用于会话键、UDP 事务号和同层站点乱序。
fn random() -> Result<u32> {
    getrandom::u32().map_err(|_| Failure::Random)
}

impl Client {
    /// 提供与 Tracker 通告一致的本机 Peer ID。
    pub(crate) fn peer_id(&self) -> [u8; 20] {
        self.settings.peer_id
    }

    pub(crate) fn peer_policy(&self) -> super::PeerPolicy {
        self.settings.peer.clone()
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

    /// 统一用指定的信任集构建 HTTP/1.1 客户端。
    fn with_roots(settings: Settings, roots: RootCertStore) -> Result<Self> {
        Ok(Self {
            settings,
            tls: http::connector(roots, false).map_err(|_| Failure::Tls)?,
        })
    }

    /// 从种子内的分组创建会话。私有任务只使用授权站点，公开托管任务可从空列表等待追加。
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
