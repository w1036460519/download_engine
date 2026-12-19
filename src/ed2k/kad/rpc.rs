//! Kad2 没有 BT 式事务号。按实际源端点串行发问，检查操作码、目标 ID、数量和发送时间。
use super::{
    Addr, Contact, Core, Ed2kError, Result,
    envelope::{MAX_OVERHEAD, Stamp},
    wire::{self, Answer, Packet, Request},
};
use crate::{
    Direction,
    network::{KadRound, NetworkError, udp::Inbound},
};
use std::{
    io,
    net::SocketAddr,
    sync::{
        Arc,
        atomic::{AtomicUsize, Ordering},
    },
    time::Duration,
};
use tokio::{
    sync::mpsc,
    time::{Instant, sleep_until, timeout},
};

pub(super) struct Pending {
    request: Request, // 本端发出的唯一问题
    sent: Instant,
    reply: mpsc::Sender<Answer>,
    peer: Option<Contact>, // 已知节点的应答通过校验后才允许缓存返回值
    protected: bool,       // 混淆请求不能用明文或无校验值的回复完成
    remaining: usize,      // 来源回复最多六个分包，其余事务只收一次
}

struct Transaction<'a> {
    core: &'a Core,
    address: Addr,
}

impl Drop for Transaction<'_> {
    fn drop(&mut self) {
        self.core.pending.lock().unwrap().remove(&self.address);
    }
}

pub(super) struct Calls<'a> {
    pub core: &'a Core,
    pub round: &'a KadRound, // 本轮查找的网络授权
    pub sent: AtomicUsize,
    pub timeouts: AtomicUsize,
    pub return_path: Stamp, // 索引反向验证使用原报文提供的返回值
}

impl<'a> Calls<'a> {
    pub fn new(core: &'a Core, round: &'a KadRound) -> Self {
        Self {
            core,
            round,
            return_path: Stamp::Plain,
            sent: Default::default(),
            timeouts: Default::default(),
        }
    }
    pub async fn request(
        &self,
        address: Addr,
        request: Request,
        known: Option<Contact>,
    ) -> Result<Answer> {
        let core = self.core;
        let (packet, protected) = core
            .crypto
            .request(address, known, self.return_path, request)?;
        if !core.allowed(address) {
            return Err(NetworkError::Policy.into());
        }
        // 在控制预算和拨号额度都就绪后才把事务置为可匹配。登记与实际发包之间不跨 await。
        let (_permit, _transaction, mut rx, version) = loop {
            core.socket.writable().await?;
            let mut admitted = None;
            let result = core
                .budget
                .control_message(Direction::Upload, packet.len(), &self.round.cancel, || {
                    if !core.allowed(address) || matches!(
                        request, Request::Publish { target,record,generation }
                            if !core.publishable(target, record.kind, generation, record.user, Some(*address.ip()))
                    ) {
                        return Err(io::ErrorKind::PermissionDenied.into());
                    }
                    let mut pending = core.pending.lock().unwrap();
                    if pending.contains_key(&address) {
                        return Err(io::ErrorKind::WouldBlock.into());
                    }
                    let sent = Instant::now();
                    let version = core.ingress.version();
                    let permit = core.probes.transmit(address, Some(request), || {
                        core.lease.send(self.round, &core.socket, address.into(), &packet, true)
                    })?;
                    let remaining = if matches!(request, Request::Sources { .. }) {
                        6
                    } else {
                        1
                    };
                    let (tx, rx) = mpsc::channel(remaining);
                    pending.insert(
                        address,
                        Pending {
                            request,
                            protected,
                            peer: known,
                            sent,
                            reply: tx,
                            remaining,
                        },
                    );
                    admitted = Some((permit, Transaction { core, address }, rx, version));
                    Ok(())
                })
                .await;
            match result {
                Ok(()) => break admitted.ok_or(Ed2kError::Cancelled)?,
                Err(e) if e.kind() == io::ErrorKind::WouldBlock => {
                    let at = core
                        .network
                        .dial_retry()
                        .unwrap_or_else(|| Instant::now() + Duration::from_millis(50));
                    sleep_until(at).await;
                }
                Err(e) if e.kind() == io::ErrorKind::PermissionDenied => {
                    return Err(NetworkError::Policy.into());
                }
                Err(e) => return Err(e.into()),
            }
        };
        self.sent.fetch_add(1, Ordering::Relaxed);
        let until = Instant::now() + self.round.timeout;
        let mut result = tokio::time::timeout_at(until, rx.recv()).await;
        // SEARCH_RES 没有结束标志。给同一节点的乱序分包预留短窗口，整轮不突破原始超时。
        if let Ok(Some(Answer::Sources(_, _, records))) = &mut result {
            let collect_until = until.min(Instant::now() + Duration::from_millis(150));
            for _ in 1..6 {
                let Ok(Some(Answer::Sources(_, _, more))) =
                    tokio::time::timeout_at(collect_until, rx.recv()).await
                else {
                    break;
                };
                records.extend(more);
            }
        }
        if self.round.cancel.is_cancelled() {
            return Err(Ed2kError::Cancelled);
        }
        if !core.allowed(address) {
            return Err(NetworkError::Policy.into());
        }
        match result {
            Ok(result) => result.ok_or(Ed2kError::Cancelled),
            Err(_) => {
                self.timeouts.fetch_add(1, Ordering::Relaxed);
                if matches!(request, Request::Find { .. })
                    && let Some(contact) = known
                    && core.ingress.uninterrupted(version)
                {
                    core.table.lock().unwrap().timeout(contact);
                }
                Err(Ed2kError::Timeout)
            }
        }
    }
}

impl Core {
    fn receive(&self, source: Addr, received: Instant, answer: Answer, stamp: Stamp) {
        let mut pending = self.pending.lock().unwrap();
        if let Some(p) = pending.get_mut(&source)
            && p.sent <= received
            && p.request.matches(&answer)
            && p.remaining > 0
        {
            match (p.protected, p.request, stamp) {
                (true, Request::Firewall { ticket, .. }, Stamp::Probe(key)) if ticket == key => {}
                (true, Request::Firewall { .. }, _) => return,
                (true, _, Stamp::Verified(key)) => {
                    if let Some(peer) = p.peer
                        && peer.version >= 6
                    {
                        self.crypto.remember(peer, key);
                    }
                }
                (false, _, Stamp::Plain) => {}
                _ => return,
            }
            p.remaining -= 1;
            let _ = p.reply.try_send(answer);
        }
    }

    fn respond(&self, source: Addr, packet: Packet) -> Option<Vec<u8>> {
        let (request, target, limit) = match packet {
            Packet::Ping => return Some(wire::pong(source)),
            Packet::Hello => return Some(wire::hello(self.local)),
            Packet::Request(request @ Request::Bootstrap) => (request, self.local.id, 20),
            Packet::Request(
                request @ Request::Find {
                    target,
                    receiver,
                    count,
                },
            ) if receiver == self.local.id => (request, target, count.min(wire::FIND) as usize),
            _ => return None,
        };
        // 初次请求的源地址未确认，只给出本机信息或最多一个转介。验证后仍按请求数量截断。
        let (mut list, limit) = {
            let table = self.table.lock().unwrap();
            let limit = if table.known(source) {
                limit
            } else {
                usize::from(matches!(request, Request::Find { .. }))
            };
            (
                if limit == 0 {
                    Vec::new()
                } else {
                    table.nearest(target)
                },
                limit,
            )
        };
        list.retain(|n| n.address != source && self.allowed(n.address));
        list.truncate(limit);
        Some(wire::answer(self.local, request, &list))
    }

    pub(super) async fn reply(
        &self,
        round: &KadRound,
        source: Addr,
        packet: &[u8],
        stamp: Stamp,
        approved: impl FnOnce() -> bool,
    ) -> io::Result<()> {
        let packet = self.crypto.reply(source, stamp, packet)?;
        self.socket.writable().await?;
        self.budget
            .control_message(Direction::Upload, packet.len(), &round.cancel, || {
                if !self.allowed(source) || !approved() {
                    return Err(io::ErrorKind::PermissionDenied.into());
                }
                self.probes
                    .transmit(source, None, || {
                        self.lease
                            .send(round, &self.socket, source.into(), &packet, false)
                    })
                    .map(|_| ())
            })
            .await
    }

    pub(super) async fn listen(self: &Arc<Self>) {
        let mut inbound = Inbound::default();
        let mut buf = [0; wire::source::MAX_BYTES + MAX_OVERHEAD + 1];
        loop {
            let result = tokio::select! {
                biased;
                _ = self.lease.close.cancelled() => return,
                result = self.socket.recv_from(&mut buf) => result,
            };
            let (n, source) = match result {
                Ok((n, SocketAddr::V4(a))) => (n, a),
                Ok(_) => continue,
                Err(e)
                    if matches!(
                        e.kind(),
                        io::ErrorKind::Interrupted
                            | io::ErrorKind::ConnectionRefused
                            | io::ErrorKind::ConnectionReset
                            | io::ErrorKind::HostUnreachable
                            | io::ErrorKind::NetworkUnreachable
                    ) =>
                {
                    continue;
                }
                Err(_) => return,
            };
            let received = Instant::now();
            let Ok(round) = self.lease.round() else {
                continue;
            };
            if !self.allowed(source) {
                continue;
            }
            let admitted = self
                .ingress
                .observe(self.budget.control_message(
                    Direction::Download,
                    n.max(1),
                    &round.cancel,
                    || Ok(()),
                ))
                .await;
            if admitted.is_err() {
                self.ingress.dropped();
                continue;
            }
            if round.cancel.is_cancelled() || !self.allowed(source) {
                continue;
            }
            if n == buf.len() {
                continue;
            }
            // eMule 直接回调与 Kad 共用端口，仍先经过同一控制预算和入站限频。
            if buf[..n].starts_with(&[0xc5, 0x95]) {
                if inbound.admit(source) {
                    self.direct_invitation(source, received, &buf[2..n]);
                }
                continue;
            }
            let hint = self.probes.hint(source, received);
            let Some((stamp, bytes)) = self.crypto.open(source, &mut buf[..n], hint) else {
                continue;
            };
            // 大型来源报文只为在途且发往该地址的查源请求解压。
            if bytes.get(1) == Some(&0x3b)
                && !self.pending.lock().unwrap().get(&source).is_some_and(|p| {
                    p.remaining > 0 && matches!(p.request, Request::Sources { .. })
                })
            {
                continue;
            }
            let Ok(packet) = wire::decode(bytes, source) else {
                continue;
            };
            if let Packet::Reply(answer) = packet {
                self.receive(source, received, answer, stamp);
            } else if let Packet::UdpCheck { error, port } = packet {
                if let Stamp::Probe(key) = stamp {
                    self.probes.udp_result(source, received, key, error, port);
                }
            } else if let Packet::TcpAck = packet {
                if matches!(stamp, Stamp::Plain | Stamp::Verified(_)) {
                    self.probes.legacy_ack(source, received);
                }
            } else if !inbound.admit(source) {
                continue;
            } else if matches!(packet, Packet::Query { .. } | Packet::Offer { .. }) {
                if matches!(stamp, Stamp::Verified(_))
                    || matches!(stamp, Stamp::Plain) && !self.crypto.protected(source)
                {
                    self.serve(round, source, packet, stamp);
                }
            } else if let Some(response) = self.respond(source, packet) {
                // 单个入站请求不能长期占用接收循环。
                let _ = self
                    .ingress
                    .observe(timeout(
                        Duration::from_millis(100),
                        self.reply(&round, source, &response, stamp, || true),
                    ))
                    .await;
            }
        }
    }
}
