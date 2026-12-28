//! BEP 15。同一轮连接和通告使用同一个已绑定远端的 UDP 套接字。连接 ID 不跨地址或轮次复用。
use super::{Announce, Failure, Reply, Result, random};
use crate::{
    Bandwidth,
    Direction::{Download, Upload},
};
use std::{
    net::{Ipv4Addr, Ipv6Addr, SocketAddr},
    time::Duration,
};
use tokio::{
    net::UdpSocket,
    time::{Instant, timeout_at},
};
use tokio_util::sync::CancellationToken;
use url::{Position, Url};

/// BEP 15 连接请求的协议标识，获取连接 ID 后由服务端签发的值替代。
const MAGIC: u64 = 0x41727101980;
/// 按 20 字节通告回复头和最多 1024 个 IPv6 端点计算的接收上限。
const MAX_RESPONSE: usize = 20 + 1024 * 18;

/// 按网络字节序依次编码连接标识、操作码和事务号，供连接和通告请求共用。
fn packet(connection: u64, action: u32, transaction: u32) -> Vec<u8> {
    let mut out = connection.to_be_bytes().to_vec();
    out.extend(action.to_be_bytes());
    out.extend(transaction.to_be_bytes());
    out
}

impl Announce {
    /// 构造 BEP 15 通告报文，并按 BEP 41 附带 URL 路径及查询参数。
    fn udp(&self, url: &Url, connection: u64, transaction: u32) -> Result<Vec<u8>> {
        let mut out = packet(connection, 1, transaction);
        out.extend(self.hash);
        out.extend(self.peer_id);
        for value in [self.down, self.left, self.up] {
            out.extend(value.to_be_bytes());
        }
        out.extend((self.event as u32).to_be_bytes());
        out.extend([0; 4]);
        out.extend(self.key.to_be_bytes());
        out.extend(self.want().to_be_bytes());
        out.extend(self.port.to_be_bytes());
        // BEP 41 的 URLData 可分段，不能截掉尾部的访问参数或依赖 IP 分片。
        for part in url[Position::BeforePath..Position::AfterQuery]
            .as_bytes()
            .chunks(255)
        {
            out.extend([2, part.len() as u8]);
            out.extend(part);
        }
        if out.len() > 1200 {
            return Err(Failure::Malformed);
        }
        Ok(out)
    }
}

pub(super) const STAGE_TIMEOUT: Duration = Duration::from_secs(20);

/// 一个固定远端的一轮 UDP 通信，连接和通告共享套接字及本地端口。
struct Datagram<'a> {
    /// 已绑定目标地址的套接字，由内核过滤其他来源的报文。
    socket: UdpSocket,
    /// 与其他协议共享的带宽预算，每次重传都要重新申请。
    budget: &'a Bandwidth,
    // 应用的整站截止，直接调用协议库时沿用调用方自己的期限。
    deadline: Option<Instant>,
    /// 网络许可的撤销信号，用于中断等待带宽的操作。
    cancel: &'a CancellationToken,
}

impl Datagram<'_> {
    /// 匹配事务号和操作码。连接 ID 过期时返回 None，交由外层重新获取。
    async fn exchange(&self, request: &[u8], expires: Option<Instant>) -> Result<Option<Vec<u8>>> {
        // 多收一个字节，区分恰好达到上限的合法回复与被套接字截断的超长报文。
        let mut data = vec![0; MAX_RESPONSE + 1];
        // 连接 ID 和通告分别从首次成功发送计时。第 15 秒重发不延长截止。
        let mut stage_end = self.deadline;
        for retry in 0..=8 {
            self.socket.writable().await?;
            let sent = self
                .budget
                .control_message(Upload, request.len(), self.cancel, || {
                    if self.cancel.is_cancelled()
                        || stage_end.is_some_and(|end| Instant::now() >= end)
                    {
                        return Err(std::io::ErrorKind::TimedOut.into());
                    }
                    if expires.is_some_and(|t| Instant::now() >= t) {
                        return Err(std::io::ErrorKind::TimedOut.into());
                    }
                    self.socket.try_send(request).map(|_| ())
                })
                .await;
            match sent {
                Ok(()) => (),
                Err(_) if self.cancel.is_cancelled() => return Err(Failure::Cancelled),
                Err(_) if stage_end.is_some_and(|end| Instant::now() >= end) => {
                    return Err(Failure::Timeout);
                }
                Err(e) if e.kind() == std::io::ErrorKind::TimedOut => return Ok(None),
                Err(e) if e.kind() == std::io::ErrorKind::WouldBlock => {
                    return Err(Failure::Busy);
                }
                Err(e) => return Err(e.into()),
            }
            // 重传等待从 15 秒起翻倍，连接 ID 有效期和外层请求超时都可能提前结束等待。
            let mut until = Instant::now() + Duration::from_secs(15 << retry);
            if retry == 0 {
                stage_end = stage_end.map(|end| end.min(Instant::now() + STAGE_TIMEOUT));
            }
            if let Some(end) = stage_end {
                until = until.min(end);
            }
            if let Some(end) = expires {
                until = until.min(end);
            }
            while let Ok(result) = timeout_at(until, self.socket.recv(&mut data)).await {
                let n = result?;
                self.budget
                    .control_message(Download, n.max(1), self.cancel, || Ok(()))
                    .await?;
                // 先结算控制预算再检查事务号。迟到的旧回复也占用带宽，但不能延长本轮等待。
                if n < 8 || data[4..8] != request[12..16] {
                    continue;
                }
                if data[..4] == 3u32.to_be_bytes() {
                    return Err(Failure::Rejected);
                }
                if data[..4] != request[8..12] {
                    continue;
                }
                if n > MAX_RESPONSE {
                    return Err(Failure::Malformed);
                }
                data.truncate(n);
                return Ok(Some(data));
            }
            if stage_end.is_some_and(|end| Instant::now() >= end) {
                return Err(Failure::Timeout);
            }
            if expires.is_some_and(|t| Instant::now() >= t) {
                return Ok(None);
            }
        }
        Err(Failure::Timeout)
    }
}

/// 先获取连接 ID，再用同一远端发送通告。ID 只在本轮有效，超过一分钟重新申请。
pub(super) async fn send(
    url: &Url,
    address: SocketAddr,
    msg: &Announce,
    budget: &Bandwidth,
    cancel: &CancellationToken,
    deadline: Option<Instant>,
) -> Result<Reply> {
    let local = if address.is_ipv4() {
        SocketAddr::from((Ipv4Addr::UNSPECIFIED, 0))
    } else {
        SocketAddr::from((Ipv6Addr::UNSPECIFIED, 0))
    };
    let socket = UdpSocket::bind(local).await?;
    socket.connect(address).await?;
    let io = Datagram {
        socket,
        budget,
        deadline,
        cancel,
    };
    loop {
        let connect = packet(MAGIC, 0, random()?);
        let response = io.exchange(&connect, None).await?.ok_or(Failure::Timeout)?;
        let id = response
            .get(8..16)
            .ok_or(Failure::Malformed)?
            .try_into()
            .map_err(|_| Failure::Malformed)?;
        let expires = Instant::now() + Duration::from_secs(60);
        let packet = msg.udp(url, u64::from_be_bytes(id), random()?)?;
        let Some(response) = io.exchange(&packet, Some(expires)).await? else {
            continue;
        };
        // BEP 15 的前两个字段已验证。随后依次为间隔、未完成节点数、做种节点数。
        let [_, _, interval, _, _, ..] = response.as_chunks::<4>().0 else {
            return Err(Failure::Malformed);
        };
        let mut reply = Reply::new(u64::from(u32::from_be_bytes(*interval)));
        reply.compact(&response[20..], address.is_ipv6())?;
        return Ok(reply);
    }
}
