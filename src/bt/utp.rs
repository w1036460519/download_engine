//! 将共享 UDP 端口绑定到当前引擎。传输层不负责决定 BT 任务和候选授权。
use super::{BtError, PeerPolicy, Result, UtpEndpoint};
use crate::EngineHandle;
use std::net::SocketAddr;
use tokio::{
    net::UdpSocket,
    time::{Instant, timeout_at},
};

impl UtpEndpoint {
    /// 按引擎策略绑定本机 UDP 地址。端口零由系统分配，allow 在收发前检查数字地址。
    /// 离线、关闭 P2P、强制代理、重复绑定或系统套接字错误时失败。换网后需要重新绑定。
    pub async fn bind(h: &EngineHandle, local: SocketAddr, allow: PeerPolicy) -> Result<Self> {
        let net = h.network();
        let epoch = Self::check_bind(&net, local)?;
        let socket = if local.is_ipv6() {
            // 必须在 bind 前设置，避免双栈系统的通配绑定抢占 IPv4 端口。
            let socket = socket2::Socket::new(socket2::Domain::IPV6, socket2::Type::DGRAM, None)?;
            socket.set_only_v6(true)?;
            socket.set_nonblocking(true)?;
            socket.bind(&local.into())?;
            UdpSocket::from_std(socket.into())?
        } else {
            UdpSocket::bind(local).await?
        };
        let local = socket.local_addr()?;
        Ok(Self::attach(
            net,
            h.bandwidth(),
            epoch,
            socket,
            local,
            allow,
        )?)
    }
}

// 关闭端口也会中断停在磁盘、元数据或正文额度上的会话。
pub(super) async fn run_until<T>(
    utp: Option<&UtpEndpoint>,
    deadline: Instant,
    transfer: impl Future<Output = Result<T>>,
) -> Result<T> {
    let transfer = timeout_at(deadline, transfer);
    if let Some(ep) = utp {
        tokio::select! {
            biased;
            _=ep.cancelled()=>Err(BtError::Cancelled),
            res=transfer=>res.map_err(|_|BtError::Timeout)?,
        }
    } else {
        transfer.await.map_err(|_| BtError::Timeout)?
    }
}
