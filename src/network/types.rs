//! 网络运行期类型。身份、候选地址和任务使用权分别建模，任何一项都不能代替文件授权。
use crate::{PeerId, Protocol, TaskId};
use std::{future::Future, net::SocketAddr, num::NonZeroUsize, pin::Pin, time::Duration};
use tokio::time::Instant;
use tokio_util::sync::CancellationToken;

/// 仅同一协议内的可信身份共用限速编号。HTTP 站点不注册为 Peer。
#[derive(Clone, Copy, Debug, Eq, PartialEq, Hash, serde::Serialize)]
pub struct PeerRef {
    pub protocol: Protocol, // BT 或 ED2K
    pub id: PeerId,         // 传给共享限速器的稳定编号
}

/// 来源绑定由控制器分配，换网后需要重新登记。
#[derive(Clone, Copy, Debug, Eq, PartialEq, Hash)]
pub struct Source {
    pub(super) serial: u64,
    pub(super) task: TaskId,
    pub(super) protocol: Protocol,
    pub(super) peer: Option<PeerRef>,
}
impl Source {
    /// 仅用于关联本次运行中的会话日志，不暴露节点地址或用户哈希。
    pub(crate) fn serial(self) -> u64 {
        self.serial
    }

    /// 返回关联任务实例，删除后重加不沿用。
    pub fn task(self) -> TaskId {
        self.task
    }
    /// 返回可用于限速的 Peer。HTTP 来源返回 None。
    pub fn peer(self) -> Option<PeerRef> {
        self.peer
    }
}

/// 每次尝试独占的编号，供回调在握手前匹配在途请求。
#[derive(Clone, Copy, Debug, Eq, PartialEq, Hash)]
pub struct AttemptId(pub(super) u64);

/// 一个物理连接的编号，双向和多流共用。
#[derive(Clone, Copy, Debug, Eq, PartialEq, Hash, serde::Serialize)]
pub struct ConnectionId(pub(super) u64);

/// 必须由驱动归一化。标识只填已验证的身份，未知时传 None。禁止传入凭据和 URL 路径。
#[derive(Clone, Eq, PartialEq, Hash)]
pub enum Endpoint {
    Http {
        authority: String, // 规范化主机和端口
        tls: Option<u64>,  // TLS 配置编号，None 表示明文
        credentials: u64,  // 凭据作用域
    },
    Bt {
        swarm: [u8; 32],            // 由协议层分配的完整种子上下文
        verified: Option<[u8; 20]>, // 对端身份，不可直接信任来源宣告
    },
    Ed2k {
        verified: Option<[u8; 16]>, // 通过身份校验的节点
        server: Option<SocketAddr>, // Low ID 所属服务器
    },
}
impl Endpoint {
    pub(super) fn protocol(&self) -> Protocol {
        match self {
            Self::Http { .. } => Protocol::Http,
            Self::Bt { .. } => Protocol::Bt,
            Self::Ed2k { .. } => Protocol::Ed2k,
        }
    }
}

/// 原生路径只列首版有驱动入口的类型。回调地址用于匹配目标，具体控制消息由协议驱动提交。
#[derive(Clone, Copy, Debug, Eq, PartialEq, Hash, Ord, PartialOrd, serde::Serialize)]
pub enum Path {
    Tcp,            // 直连或经强制代理的 TCP
    Utp,            // BT µTP
    ServerCallback, // ED2K 同服务器回调
    UdpCallback,    // ED2K 直接 UDP 回调
    Buddy,          // ED2K Kad Buddy
    Assisted,       // 经双方授权协商的点对点通道
}

impl Path {
    pub(super) fn callback(self) -> bool {
        matches!(self, Self::ServerCallback | Self::UdpCallback | Self::Buddy)
    }
}

/// 一个本网络版本内可尝试的地址。地址改变时独立记录成功和失败。
#[derive(Clone, Copy, Eq, PartialEq, Hash)]
pub struct Route {
    pub path: Path,          // 手工登记不接受 Assisted
    pub address: SocketAddr, // 已由驱动解析并通过地址策略的目标
}

/// 经上层验证的短期邀请。仅持有不透明票据引用，禁止记录或持久化凭据。
#[derive(Clone, Eq, PartialEq)]
pub struct Invitation {
    pub epoch: u64,       // 取得本次授权的网络版本
    pub ticket: [u8; 32], // 一次性票据引用
    pub node: [u8; 32],   // 预期的对端公钥身份
    pub expires: Instant, // 此单调时间后不可用于新协商
}

/// 可信协议驱动提供的任务来源。授权仅对本实例生效。
#[derive(Clone)]
pub struct SourceSpec {
    pub epoch: u64,                     // 发现地址前读取的网络版本，不能在提交时重写
    pub endpoint: Endpoint,             // 协议上下文
    pub scope: u64,                     // 隔离不同用户或授权域
    pub routes: Vec<Route>,             // 原生候选
    pub expires: Instant,               // 来源有效期
    pub private: bool,                  // 私有资源禁止服务协助
    pub invitation: Option<Invitation>, // None 表示没有协助授权
}

/// 强制代理。驱动按配置编号取凭据，仅允许经此代理建立 TCP 通道。
#[derive(Clone, Copy, Eq, PartialEq)]
pub struct Proxy {
    pub address: SocketAddr, // 物理拨号地址
    pub profile: u64,        // 包含代理类型与认证范围的配置编号
}

/// 应用明确授权的路径。默认关闭协调服务，始终禁止中继。
#[derive(Clone, Copy, Eq, PartialEq)]
pub struct Policy {
    pub proxy: Option<Proxy>, // None 表示直连
    pub p2p: bool,            // 允许 BT 和 ED2K
    pub assistance: bool,     // 仅启用已注入且已授权的服务
}
impl Default for Policy {
    fn default() -> Self {
        Self {
            proxy: None,
            p2p: true,
            assistance: false,
        }
    }
}

/// 调用方提供所有资源边界。次数使用过去一秒的滑动窗口，零代表不准入。
/// 同一 BT 任务同版本同地址的内建出站路径共用一个 sources 名额。
/// TCP、普通 µTP 和临时协调 µTP 各占一条 routes，物理连接仍逐次申请。
#[derive(Clone, Copy)]
pub struct Limits {
    pub connections: usize,            // 物理连接与在途尝试总数
    pub per_task: usize,               // 单任务物理连接
    pub per_ip: usize,                 // 同一实际地址
    pub per_origin: usize,             // 每 HTTP 站点
    pub streams_per_connection: usize, // 每物理连接的最大逻辑使用权数
    pub task_streams: usize,           // 每任务最大逻辑使用权数
    pub sources: usize,                // 每任务候选来源上限
    pub routes: usize,                 // 每个来源的原生路径上限
    pub dialing: usize,                // 并发拨号
    pub dials_per_second: usize,       // 拨号速率
    pub inbound: usize,                // 入站物理连接及握手
    pub callback_reserve: usize,       // 总容量与入站容量中留给匹配回调的数量
    pub negotiations: usize,           // 同时协商上限
    pub probes: usize,                 // 同时允许的协助路径连通性尝试
    pub tickets: usize,                // 本地一次性票据记录上限，满时拒绝新协商
    pub timeout: Duration,             // 一轮路由尝试总时限
    pub attempt_timeout: Duration,     // 单次拨号或入站握手时限
    pub retry: Duration,               // 路径超时或不可达后的固定冷却时间
}

/// 驱动必须区分网络故障和协议拒绝。只有不可达、超时才会触发协助。
#[derive(Clone, Copy, Debug, Eq, PartialEq, Hash)]
pub enum Failure {
    Unreachable,
    Timeout,
    Refused,
    Credentials,
    Content,
    Queued,
    Throttled,
    ServiceOffline,
    Revoked,
}
impl Failure {
    pub(super) fn retryable(self) -> bool {
        matches!(self, Self::Unreachable | Self::Timeout)
    }
}

/// 单次通道或路径申请的结果。资源不足不计入路径失败。
#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub enum NetworkError {
    Control(crate::Error), // 任务状态或控制器拒绝
    Capacity,              // 等待资源释放再申请
    Policy,                // 当前网络策略不允许
    Stale,                 // 来源过期、版本变化或已取消
    RetryAt(Instant),      // 候选退避最早截止时间
    Failed(Failure),       // 驱动确认的失败原因
}
impl From<crate::Error> for NetworkError {
    fn from(value: crate::Error) -> Self {
        Self::Control(value)
    }
}
impl std::fmt::Display for NetworkError {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        match self {
            Self::Control(e) => e.fmt(f),
            Self::Capacity => f.write_str("连接额度不足"),
            Self::Policy => f.write_str("网络策略禁止"),
            Self::Stale => f.write_str("通道已撤销或过期"),
            Self::RetryAt(t) => write!(f, "路径退避至 {t:?}"),
            Self::Failed(reason) => write!(f, "路径失败 {reason:?}"),
        }
    }
}
impl std::error::Error for NetworkError {}

/// 协调服务请求。服务仅参与配对，不能接收文件数据。
#[derive(Clone)]
pub struct Offer {
    pub attempt: AttemptId,        // 尝试编号
    pub epoch: u64,                // 当前网络版本
    pub protocol: Protocol,        // 已授权协议
    pub invitation: Invitation,    // 双方同意后的提示
    pub deadline: Instant,         // 不晚于票据过期
    pub cancel: CancellationToken, // 取消后停止探测
}

/// 服务返回的点对点候选，必须匹配发出的请求。禁止转成中继。
pub struct RoutePlan {
    pub attempt: AttemptId,  // 回显尝试
    pub epoch: u64,          // 回显网络版本
    pub node: [u8; 32],      // 确认的公钥身份
    pub address: SocketAddr, // 服务校验过的候选
}

/// 一次由内核批准的物理连接。传输实现保管套接字，必须在取消时关闭。
#[derive(Clone)]
pub struct Dial {
    pub attempt: AttemptId,        // 回调关联编号
    pub connection: ConnectionId,  // 驱动保存传输的索引
    pub epoch: u64,                // 换网即失效
    pub endpoint: Endpoint,        // 原协议预期身份
    pub route: Route,              // 目标与路径
    pub proxy: Option<Proxy>,      // Some 时严禁绕行
    pub node: Option<[u8; 32]>,    // 协助通道还需验证节点身份
    pub deadline: Instant,         // 握手截止时间
    pub cancel: CancellationToken, // 尝试失败或连接回收时关闭
}

/// 仅在协议握手和身份检查通过后提交。流数必须由协议实际协商。
pub struct Handshake {
    pub endpoint: Endpoint,     // 由握手确认的上下文
    pub node: Option<[u8; 32]>, // 协助通道必须提供认证结果
    pub streams: NonZeroUsize,  // 本次协商可承载的使用权数量
}

/// 可取消的驱动调用。取消时 future 可被直接丢弃，派生工作须响应取消令牌。
pub type DriverFuture<'a, T> = Pin<Box<dyn Future<Output = Result<T, Failure>> + Send + 'a>>;

/// 自研驱动只在收到拨号许可后建立连接，失败不得自行绕行。控制报文使用引擎的共享控制预算。
pub trait Transport: Send + Sync {
    /// 单次请求独占底层套接字时返回 true。此类握手不得与其他任务合并。
    fn exclusive(&self) -> bool {
        false
    }

    /// 验证原协议上下文和可选的节点身份，返回已确认的握手或明确的失败原因。
    fn connect(&self, plan: Dial) -> DriverFuture<'_, Handshake>;
}

/// 可选协调服务。调用方验证票据，服务只在双方授权后返回候选。
pub trait RendezvousProvider: Send + Sync {
    /// 仅对当前尝试协调，失败返回原因。取消或超时须释放协商状态。
    fn negotiate(&self, offer: Offer) -> DriverFuture<'_, RoutePlan>;
}
