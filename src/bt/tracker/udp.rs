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

const MAGIC: u64 = 0x41727101980;
const MAX_RESPONSE: usize = 20 + 1024 * 18;

fn packet(connection: u64, action: u32, transaction: u32) -> Vec<u8> {
    let mut out = connection.to_be_bytes().to_vec();
    out.extend(action.to_be_bytes());
    out.extend(transaction.to_be_bytes());
    out
}

impl Announce {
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

struct Datagram<'a> {
    socket: UdpSocket,     // 内核过滤非目标地址的回复
    budget: &'a Bandwidth, // 每次重传也要重新获得许可
    cancel: &'a CancellationToken,
}

impl Datagram<'_> {
    async fn exchange(&self, request: &[u8], expires: Option<Instant>) -> Result<Option<Vec<u8>>> {
        let mut data = vec![0; MAX_RESPONSE + 1];
        for retry in 0..=8 {
            self.socket.writable().await?;
            let sent = self
                .budget
                .control_message(Upload, request.len(), self.cancel, || {
                    if expires.is_some_and(|t| Instant::now() >= t) {
                        return Err(std::io::ErrorKind::TimedOut.into());
                    }
                    self.socket
                        .try_send(request)
                        .map(|n| self.budget.sockets.tracker_udp.sent(n))
                })
                .await;
            match sent {
                Ok(()) => (),
                Err(e) if e.kind() == std::io::ErrorKind::TimedOut => return Ok(None),
                Err(e) if e.kind() == std::io::ErrorKind::WouldBlock => {
                    return Err(Failure::Busy);
                }
                Err(e) => return Err(e.into()),
            }
            let mut until = Instant::now() + Duration::from_secs(15 << retry);
            if let Some(end) = expires {
                until = until.min(end);
            }
            while let Ok(result) = timeout_at(until, self.socket.recv(&mut data)).await {
                let n = result?;
                self.budget.sockets.tracker_udp.received(n);
                self.budget
                    .control_message(Download, n.max(1), self.cancel, || Ok(()))
                    .await?;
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
            if expires.is_some_and(|t| Instant::now() >= t) {
                return Ok(None);
            }
        }
        Err(Failure::Timeout)
    }
}

pub(super) async fn send(
    url: &Url,
    address: SocketAddr,
    msg: &Announce,
    budget: &Bandwidth,
    cancel: &CancellationToken,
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
        if response.len() < 20 {
            return Err(Failure::Malformed);
        }
        let interval =
            u32::from_be_bytes(response[8..12].try_into().map_err(|_| Failure::Malformed)?);
        let mut reply = Reply::new(u64::from(interval));
        reply.compact(&response[20..], address.is_ipv6())?;
        return Ok(reply);
    }
}
