//! 每个方向最多一次在途观察。请求发出前、任务取消后和旧网络的事件均不改变结论。
use super::{
    Addr, Contact, Ed2kError, Error, Instant, Ipv4Addr, NetworkError, Observation, Reachability,
    Request, Result, SocketAddr, Status,
};
use crate::network::{Incoming, Network};
use std::{collections::HashMap, io, sync::Mutex, time::Duration};
use tokio::{net::TcpStream, sync::oneshot};

const RETRY: Duration = Duration::from_secs(60);
const QUIET: Duration = Duration::from_secs(600);
const MAX_HOSTS: usize = 2048;

#[derive(Clone, Copy)]
pub(super) enum Kind {
    Tcp(Contact),   // 已完成往返的 Kad2 路由节点
    Udp(Addr, u16), // TCP 观察端点、可选映射端口
}

pub(super) enum Event {
    Tcp(TcpStream, Incoming, oneshot::Receiver<()>), // 仍需完成入站握手和确认
    Udp(u16),                                        // 回包报告的实际端口
    Biased,                                          // 对方已知本机，结果不能作为证据
}

struct Attempt {
    ticket: u32,                                 // 只用于本轮指定端点的回复
    peer: Addr,                                  // UDP 测试握手完成后切换到实际预期的 UDP 端点
    sent: Option<Instant>,                       // 最后一段成功提交的时间，之前拒收证据
    ports: [u16; 2],                             // 内部和可选外部端口，零值不参与匹配
    send: Option<oneshot::Sender<Event>>,        // 每轮只接收一次匹配的回连或回包
    ack: Option<(Instant, oneshot::Sender<()>)>, // 本轮实际回连后才允许 UDP 确认
}

#[derive(Default)]
struct Slot {
    active: Option<Attempt>, // 由 Active 析构时移除
    status: Status,          // 上次完成的状态，在途检查不覆盖未到期的证据
    retry: Option<Instant>,  // 该方向最早允许的下次检查时间
}
impl Slot {
    fn status(&self) -> Status {
        if self.active.is_some() {
            return Status::Checking;
        }
        match self.status {
            Status::Reachable(o) if o.until <= Instant::now() => Status::Unknown,
            value => value,
        }
    }
}

#[derive(Default)]
struct Book {
    tcp: Slot,                             // 请求 TCP 回连
    udp: Slot,                             // 请求独立的 UDP 入站
    contacted: HashMap<Ipv4Addr, Instant>, // 近期主动发过 UDP 的 IP 不能用作独立观察者
    saturated: Option<Instant>,            // 满表时保守拒绝，不能逐出有效记录来接受不独立的观察
}

impl Book {
    fn independent(&self, ip: Ipv4Addr) -> bool {
        let now = Instant::now();
        self.saturated.is_none_or(|until| until <= now)
            && self.contacted.get(&ip).is_none_or(|until| *until <= now)
    }
    fn record(&mut self, ip: Ipv4Addr, now: Instant) {
        if self.contacted.len() >= MAX_HOSTS && !self.contacted.contains_key(&ip) {
            self.contacted.retain(|_, until| *until > now);
            if self.contacted.len() >= MAX_HOSTS {
                self.saturated = Some(now + QUIET);
                return;
            }
        }
        self.contacted.insert(ip, now + QUIET);
    }
}

#[derive(Default)]
pub(in crate::ed2k::kad) struct Probes(Mutex<Book>);

pub(super) struct Active<'a> {
    state: &'a Probes, // 退出时清除轮次，包括调用方主动撤销
    kind: Kind,        // 只更新本方向
    result: Status,    // 收齐全部证据后才登记成功
}

impl Active<'_> {
    pub fn complete(&mut self, proof: Observation) {
        self.result = Status::Reachable(proof);
    }
}

impl Drop for Active<'_> {
    fn drop(&mut self) {
        let mut book = self.state.0.lock().unwrap();
        let slot = match self.kind {
            Kind::Tcp(_) => &mut book.tcp,
            Kind::Udp(..) => &mut book.udp,
        };
        if slot.active.take().is_some_and(|a| a.sent.is_some()) {
            slot.retry = Some(Instant::now() + RETRY);
        }
        // 重验失败不否定同一网络中尚未过期的实际入站记录。
        if !matches!(slot.status(), Status::Reachable(_))
            || matches!(self.result, Status::Reachable(_))
        {
            slot.status = self.result;
        }
    }
}

impl Probes {
    pub(super) fn start(
        &self,
        kind: Kind,
        ticket: u32,
    ) -> Result<(Active<'_>, oneshot::Receiver<Event>)> {
        let mut book = self.0.lock().unwrap();
        let (slot, peer, external) = match kind {
            Kind::Tcp(c) => (&mut book.tcp, c.address, 0),
            Kind::Udp(addr, ext) => {
                if !book.independent(*addr.ip()) {
                    return Err(Ed2kError::Capability);
                }
                (&mut book.udp, addr, ext)
            }
        };
        if slot.active.is_some() {
            return Err(Error::Busy.into());
        }
        if let Some(at) = slot.retry
            && at > Instant::now()
        {
            return Err(NetworkError::RetryAt(at).into());
        }
        let (send, rx) = oneshot::channel();
        slot.active = Some(Attempt {
            ticket,
            peer,
            sent: None,
            ports: [0, external],
            send: Some(send),
            ack: None,
        });
        Ok((
            Active {
                state: self,
                kind,
                result: Status::Inconclusive,
            },
            rx,
        ))
    }
    pub(in crate::ed2k::kad) fn snapshot(&self) -> Reachability {
        let b = self.0.lock().unwrap();
        Reachability {
            tcp: b.tcp.status(),
            udp: b.udp.status(),
        }
    }
    pub(super) fn independent(&self, ip: Ipv4Addr) -> bool {
        self.0.lock().unwrap().independent(ip)
    }

    // 与最后一次非阻塞写入共同登记，未发完请求或还在等待本地令牌时不能采纳回复。
    pub(super) fn write_udp_request(
        &self,
        socket: &TcpStream,
        peer: Addr,
        port: u16,
        ticket: u32,
        bytes: &[u8],
    ) -> Result<usize> {
        let mut b = self.0.lock().unwrap();
        if !b.independent(*peer.ip()) {
            return Err(Ed2kError::Capability);
        }
        let a = b
            .udp
            .active
            .as_mut()
            .filter(|a| a.ticket == ticket)
            .ok_or(Ed2kError::Cancelled)?;
        let now = Instant::now();
        let n = socket.try_write(bytes)?;
        if n == 0 {
            return Err(Ed2kError::Io(io::ErrorKind::WriteZero));
        }
        if n == bytes.len() {
            a.peer = peer;
            a.ports[0] = port;
            a.sent = Some(now);
        }
        Ok(n)
    }

    // 与实际 UDP 写入共同加锁。失败的写入不能启用回连，也不消耗观察者资格。
    pub fn transmit<T>(
        &self,
        addr: Addr,
        req: Option<Request>,
        send: impl FnOnce() -> io::Result<T>,
    ) -> io::Result<T> {
        let mut b = self.0.lock().unwrap();
        let now = Instant::now();
        let result = send()?;
        if let Some(Request::Firewall { ticket, .. }) = req
            && let Some(attempt) = &mut b.tcp.active
            && attempt.ticket == ticket
            && attempt.peer == addr
        {
            attempt.sent = Some(now);
        }
        b.record(*addr.ip(), now);
        Ok(result)
    }
    pub fn hint(&self, peer: Addr, received: Instant) -> Option<(u32, u8)> {
        let b = self.0.lock().unwrap();
        for (slot, op) in [(&b.tcp, 0x58), (&b.udp, 0x62)] {
            if let Some(a) = &slot.active
                && a.peer == peer
                && a.sent.is_some_and(|at| at <= received)
            {
                return Some((a.ticket, op));
            }
        }
        None
    }
    pub fn udp_result(&self, addr: Addr, received: Instant, ticket: u32, error: u8, port: u16) {
        let mut b = self.0.lock().unwrap();
        if let Some(a) = &mut b.udp.active
            && a.peer == addr
            && a.ticket == ticket
            && a.sent.is_some_and(|at| at <= received)
            && port != 0
            && a.ports.contains(&port)
            && let Some(tx) = a.send.take()
        {
            let _ = tx.send(if error == 0 {
                Event::Udp(port)
            } else {
                Event::Biased
            });
        }
    }
    pub fn legacy_ack(&self, addr: Addr, received: Instant) {
        let mut b = self.0.lock().unwrap();
        if let Some(a) = &mut b.tcp.active
            && a.peer == addr
            && a.ack.as_ref().is_some_and(|(at, _)| *at <= received)
            && let Some((_, tx)) = a.ack.take()
        {
            let _ = tx.send(());
        }
    }
    pub(super) fn accept(
        &self,
        socket: TcpStream,
        port: u16,
        network: &Network,
    ) -> std::result::Result<(), TcpStream> {
        let (Ok(SocketAddr::V4(peer)), Ok(SocketAddr::V4(local))) =
            (socket.peer_addr(), socket.local_addr())
        else {
            return Err(socket);
        };
        let mut b = self.0.lock().unwrap();
        if local.port() == port
            && let Some(a) = &mut b.tcp.active
            && a.peer.ip() == peer.ip()
            && a.sent.is_some()
            && a.send.is_some()
            && let Ok(permit) = network.inbound(peer.into(), None)
            && let Some(tx) = a.send.take()
        {
            let (ack, rx) = oneshot::channel();
            if let Err(Event::Tcp(socket, _, _)) = tx.send(Event::Tcp(socket, permit, rx)) {
                return Err(socket);
            }
            a.ack = Some((Instant::now(), ack));
            return Ok(());
        }
        Err(socket)
    }
}
