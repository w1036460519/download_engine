//! BT v1、纯 v2 和混合种子下载及分享。任务持有单一布局和分片状态，各连接独立协商协议。
mod bencode;
mod connect;
pub(crate) use connect::accept_shared;
pub mod dht;
pub(crate) mod diagnostics;
pub(crate) use diagnostics::bt_log;
pub mod discovery;
pub use crate::network::utp::Endpoint as UtpEndpoint;
pub use discovery::{Peer, PeerPolicy};
mod extension;
mod hybrid;
mod magnet;
use crate::integrity::{BLOCK, MAX_PADDING, merkle};
pub(crate) mod catalog;
mod meta;
mod mse;
pub mod pex;
mod pieces;
mod proof;
mod proof_upload;
pub(crate) mod resume;
mod session;
pub mod tracker;
mod upload;
mod utp;
mod v2;
mod wire;

pub use magnet::{Magnet, MagnetTask, Metadata};
pub use meta::{File, Torrent};
pub use mse::{Encryption, Payload, Policy};
pub(crate) use pieces::Registry;
pub use pieces::Task;

use crate::{Error, network::NetworkError, transfer::DiskId};
use std::{io, time::Duration};

/// 指定拨号时使用的寻址版本。混合种子的 v1 握手允许对端按 BEP 52 升级。
#[derive(
    Clone, Copy, Debug, PartialEq, Eq, PartialOrd, Ord, Hash, serde::Serialize, serde::Deserialize,
)]
pub enum Swarm {
    V1, // 发送原始 info 字典的 SHA-1
    V2, // 发送完整 SHA-256 的前 20 字节
}

/// 连接参数由上层提供。只在调用方明确选择的地址间通信。
#[derive(Clone, Copy)]
pub struct Config {
    pub peer_id: [u8; 20],               // 调用方为本客户端生成的本机标识
    pub expected_peer: Option<[u8; 20]>, // 若已知，握手必须匹配。此字段不能证明对端身份
    pub disk: DiskId,                    // 存储层分配的实际磁盘编号
    pub idle_timeout: Duration, // 握手总时限及会话空闲上限，托管连接按正文进展和暂停状态计时
    pub encryption: Encryption, // 当前连接的 MSE/PE 协商策略
}

/// 错误不包含远端提供的路径、地址、种子内容或原始报文。
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum BtError {
    Magnet,                // 无效或相互矛盾的磁力参数
    Identity,              // 完整元数据与请求的标识不一致
    MetadataSize,          // 元数据扩展握手未给出有效的总字节数
    MetadataRejected,      // 对端不支持、禁用或明确拒绝元数据和片层请求
    Private,               // 未通过私有资源的来源限制
    Metainfo,              // 非法的 bencode 或种子元数据
    Unsupported,           // 暂不支持的种子类型或发现策略
    Layout,                // 本地授权映射和种子不匹配
    Handshake,             // 握手、种子或指定节点不匹配
    Encryption,            // MSE 协商或策略校验失败
    HandshakeInterrupted,  // 等待初始握手应答时连接关闭或超时
    Wire,                  // 无效消息、块范围或响应次序
    Integrity(u32),        // 整片哈希不匹配，参数是片号
    HashConflict(u32),     // 混合种子的两套校验只有一种通过
    Proof,                 // v2 对端提供的哈希证明未通过校验
    Cancelled,             // 通道或任务被撤销
    Timeout,               // 截止时间或空闲超时
    Kernel(Error),         // 任务、存储或窗口错误
    Network(NetworkError), // 网络准入或握手错误
    Io(io::ErrorKind),     // 传输错误
}

impl std::fmt::Display for BtError {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        match self {
            Self::Magnet => f.write_str("无效的磁力链接"),
            Self::Identity => f.write_str("磁力标识与元数据不匹配"),
            Self::MetadataSize => f.write_str("对端未提供有效的元数据大小"),
            Self::MetadataRejected => f.write_str("对端无法提供所需元数据或片层"),
            Self::Private => f.write_str("私有种子需要指定 Tracker 授权的来源"),
            Self::Metainfo => f.write_str("无效的种子元数据"),
            Self::Unsupported => f.write_str("当前驱动不支持该种子"),
            Self::Layout => f.write_str("文件布局与种子不一致"),
            Self::Handshake => f.write_str("BT 握手不匹配"),
            Self::Encryption => f.write_str("BT 连接加密协商失败"),
            Self::HandshakeInterrupted => f.write_str("BT 握手应答中断"),
            Self::Wire => f.write_str("无效的 BT 消息"),
            Self::Integrity(index) => write!(f, "第 {index} 片校验失败"),
            Self::HashConflict(index) => write!(f, "第 {index} 片的 v1 与 v2 校验结果不一致"),
            Self::Proof => f.write_str("BT v2 哈希证明无效"),
            Self::Cancelled => f.write_str("BT 连接已撤销"),
            Self::Timeout => f.write_str("BT 请求超时"),
            Self::Kernel(e) => e.fmt(f),
            Self::Network(e) => e.fmt(f),
            Self::Io(e) => write!(f, "BT 传输失败 {e:?}"),
        }
    }
}
impl std::error::Error for BtError {}
impl From<Error> for BtError {
    fn from(value: Error) -> Self {
        match value {
            Error::TimedOut => Self::Timeout,
            Error::Stale => Self::Cancelled,
            _ => Self::Kernel(value),
        }
    }
}
impl From<NetworkError> for BtError {
    fn from(value: NetworkError) -> Self {
        Self::Network(value)
    }
}
impl From<io::Error> for BtError {
    fn from(value: io::Error) -> Self {
        match value.kind() {
            io::ErrorKind::Interrupted => Self::Cancelled,
            io::ErrorKind::TimedOut => Self::Timeout,
            kind => Self::Io(kind),
        }
    }
}
type Result<T> = std::result::Result<T, BtError>;
