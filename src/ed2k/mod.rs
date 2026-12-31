//! ED2K 传输、Server 和 Kad2 来源发现。内核提供连接、队列、限速与存储，文件身份由链接和经过验证的哈希集确定。
mod block;
mod callback;
mod connect;
pub(crate) mod diagnostics;
pub use diagnostics::Ed2kLog;
mod hello;
mod ident;
pub(crate) mod inbound;
pub mod kad;
mod link;
mod obfuscation;
mod queue;
pub mod server;
mod session;
mod sources;
mod sx;
mod task;
pub(crate) mod timing;
mod upload;
mod wire;

pub use ident::{CreditId, IdentState, enable_secure_ident};
pub use link::Link;
pub(crate) use link::MAX_SOURCES;
pub use obfuscation::PeerCrypt;
pub use queue::{QueuePosition, QueueReply};
pub(crate) use sources::valid as valid_peer;
pub use sources::{Candidate, Origin};
pub use sx::Exchange;
pub(crate) use task::Registry;
pub use task::{PeerState, Task};

use crate::{Error, network::NetworkError, transfer::DiskId};
use std::{io, num::NonZeroU16, time::Duration};

/// 同步审核 IPv4 端点，回调不可阻塞。任务来源、Server 与 Kad 各自提供策略实例。
pub type PeerPolicy = std::sync::Arc<dyn Fn(std::net::SocketAddrV4) -> bool + Send + Sync>;

/// 可向 ED2K 索引发布的内容。是否收录由目标索引决定。
pub use crate::model::Coverage as Publication;

/// ED2K 一个完整校验片的字节数，末片可短于该值。
pub const PART_SIZE: u64 = 9_728_000;
/// E1 单个出站请求的最大正文长度，实际请求还受窗口约束。
pub const BLOCK_SIZE: usize = 184_320;
type Hash = [u8; 16];
const LEGACY_MAX: u64 = 4_290_048_000; // 传统客户端可表示的最大文件长度
type Result<T> = std::result::Result<T, Ed2kError>;

/// 同一客户端在各连接上使用相同的本机身份。对端的用户哈希只用于匹配预期值。
#[derive(Clone, Copy)]
pub struct Config {
    pub user_hash: [u8; 16],             // 本机用户标识，不可全零
    pub port: NonZeroU16,                // 本机对外声明的 TCP 端口
    pub expected_user: Option<[u8; 16]>, // 已知时核对对端，不能代替安全身份验证
    pub disk: DiskId,                    // 文件所在物理磁盘
    pub idle_timeout: Duration,          // 握手和活跃帧的等待上限
    pub crypt: PeerCrypt,                // 仅控制 Peer TCP，不改变 Kad UDP 和 Server 传输
    pub compression: bool,               // 是否接受和发送 zlib 压缩块
}

/// 未通过验证的字节不会成为可分享的断点。错误中不附带原始链接、远端标签或路径。
#[derive(Debug, Clone, Copy, Eq, PartialEq)]
pub enum Ed2kError {
    Link,                  // 链接格式、文件名或大小非法
    HashSet,               // 哈希集数量、空片或文件根不符
    Handshake,             // 用户标识和握手标签不符合协议
    ServerRejected,        // Server 明确拒绝登录或分配了零 ID
    BothLowId,             // 双方都是 Low ID，不能通过同一 Server 回连
    NoRoute,               // Kad2 没有可用的直接应答节点
    Capability,            // 对端未协商所需能力
    Wire,                  // 帧长度、操作码、文件标识或区间错误
    Unavailable,           // 来源无此文件或当前无可用分片
    Compression,           // 压缩流非法、越界或未正常收尾
    Integrity(u16),        // 片号对应的实际 MD4 不符
    Kernel(Error),         // 调度或存储错误
    Network(NetworkError), // 网络准入或连接错误
    Cancelled,             // 任务、方向或连接撤销
    Timeout,               // 空闲或调用方截止时间
    Io(io::ErrorKind),     // 套接字错误
}
impl std::fmt::Display for Ed2kError {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        match self {
            Self::Link => f.write_str("ED2K 文件链接无效"),
            Self::HashSet => f.write_str("ED2K 哈希集不匹配"),
            Self::Handshake => f.write_str("ED2K 握手失败"),
            Self::ServerRejected => f.write_str("ED2K 服务器拒绝登录"),
            Self::BothLowId => f.write_str("双方均为 Low ID，无法使用 ED2K 服务器回调"),
            Self::NoRoute => f.write_str("Kad2 没有可用路由"),
            Self::Capability => f.write_str("缺少必要的 ED2K 传输能力"),
            Self::Wire => f.write_str("ED2K 消息格式或状态错误"),
            Self::Unavailable => f.write_str("来源没有可用分片"),
            Self::Compression => f.write_str("ED2K 压缩数据无效"),
            Self::Integrity(i) => write!(f, "ED2K 第 {i} 片校验失败"),
            Self::Kernel(e) => e.fmt(f),
            Self::Network(e) => e.fmt(f),
            Self::Cancelled => f.write_str("ED2K 连接已撤销"),
            Self::Timeout => f.write_str("ED2K 请求超时"),
            Self::Io(e) => write!(f, "ED2K 传输失败 {e:?}"),
        }
    }
}
impl std::error::Error for Ed2kError {}
impl From<Error> for Ed2kError {
    fn from(e: Error) -> Self {
        match e {
            Error::Stale => Self::Cancelled,
            Error::TimedOut => Self::Timeout,
            _ => Self::Kernel(e),
        }
    }
}
impl From<NetworkError> for Ed2kError {
    fn from(e: NetworkError) -> Self {
        Self::Network(e)
    }
}
impl From<io::Error> for Ed2kError {
    fn from(e: io::Error) -> Self {
        match e.kind() {
            io::ErrorKind::Interrupted => Self::Cancelled,
            io::ErrorKind::TimedOut => Self::Timeout,
            k => Self::Io(k),
        }
    }
}
