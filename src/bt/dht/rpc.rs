//! 在单个 UDP 端口上按事务号、源地址、预期节点及任务撤销状态分派应答。
use super::{
    Addr, Contact, Core, Failure, Id, Result, Tid, random,
    store::{Inbound, Store, Tokens},
    valid,
    wire::{self, Answer, Method, Packet},
};
pub(super) use crate::network::udp::Ingress;
use crate::{
    Direction,
    network::{Discovery, NetworkError},
};
use std::{net::SocketAddr, time::Duration};
use tokio::{
    sync::oneshot,
    time::{Instant, sleep_until, timeout},
};
use tokio_util::sync::CancellationToken;

pub(super) struct Pending {
    addr: Addr,           // 查询的唯一实际目标
    expected: Option<Id>, // 仅引导地址可以没有预期 ID
    result: Option<oneshot::Sender<Result<Answer>>>,
}

struct Transaction<'a> {
    core: &'a Core,
    tid: Tid,
}
impl Drop for Transaction<'_> {
    fn drop(&mut self) {
        self.core.pending.lock().unwrap().remove(&self.tid);
    }
}

impl Core {
    pub(super) fn allowed(&self, addr: Addr) -> bool {
        valid(addr) && addr != self.local.addr && (self.settings.node)(addr.into())
    }

    fn reserve(
        &self,
        addr: Addr,
        expected: Option<Id>,
    ) -> Result<(Transaction<'_>, oneshot::Receiver<Result<Answer>>)> {
        let mut pending = self.pending.lock().unwrap();
        if pending.len() >= 32 {
            return Err(Failure::Busy);
        }
        let mut tid = random()?;
        while pending.contains_key(&tid) {
            tid = random()?;
        }
        let (result, rx) = oneshot::channel();
        pending.insert(
            tid,
            Pending {
                addr,
                expected,
                result: Some(result),
            },
        );
        Ok((Transaction { core: self, tid }, rx))
    }

    fn receive(&self, addr: Addr, tid: &[u8], answer: Result<Answer>) {
        let Ok(key) = <&Tid>::try_from(tid) else {
            return;
        };
        let mut pending = self.pending.lock().unwrap();
        let Some(p) = pending.get_mut(key) else {
            return;
        };
        if addr != p.addr
            || answer
                .as_ref()
                .is_ok_and(|r| r.id == self.local.id || p.expected.is_some_and(|id| id != r.id))
        {
            return;
        }
        if let Some(tx) = p.result.take() {
            let _ = tx.send(answer);
        }
    }

    async fn send(
        &self,
        addr: Addr,
        packet: &[u8],
        generation: u64,
        cancel: Option<&CancellationToken>,
    ) -> Result<()> {
        if packet.is_empty() || packet.len() > wire::MAX_PACKET {
            return Err(Failure::Invalid);
        }
        self.socket.writable().await?;
        let stop = cancel.unwrap_or(&self.lease.cancel);
        self.budget
            .control_message(Direction::Upload, packet.len(), stop, || {
                if !self.allowed(addr) {
                    return Err(std::io::ErrorKind::PermissionDenied.into());
                }
                self.lease
                    .send(
                        generation,
                        cancel,
                        &self.socket,
                        packet,
                        SocketAddr::V4(addr),
                    )
                    .map(|n| self.budget.sockets.dht.sent(n))
            })
            .await?;
        Ok(())
    }

    pub(super) async fn request(
        &self,
        round: &Discovery,
        addr: Addr,
        expected: Option<Id>,
        method: Method,
    ) -> Result<Answer> {
        if !self.allowed(addr) || expected == Some(self.local.id) {
            return Err(Failure::Rejected);
        }
        let generation = self.lease.generation().ok_or(Failure::Cancelled)?;
        // 等待拨号或速率许可不属于远端延迟。仅在请求已经成功发出后启动应答计时。
        let _permit = loop {
            match round.query(addr.into()) {
                Ok(q) => break q,
                Err(NetworkError::Capacity) => {
                    let at = self
                        .net
                        .dial_retry()
                        .unwrap_or_else(|| Instant::now() + Duration::from_millis(50));
                    sleep_until(at).await;
                }
                Err(e) => return Err(e.into()),
            }
        };
        let (transaction, rx) = self.reserve(addr, expected)?;
        let packet = wire::query(self.local.id, &transaction.tid, &method);
        let version = self.ingress.version();
        self.send(addr, &packet, generation, Some(&round.cancel))
            .await?;
        let received = timeout(round.limits.attempt_timeout.min(Duration::from_secs(5)), rx).await;
        if round.cancel.is_cancelled() || self.lease.generation() != Some(generation) {
            return Err(Failure::Cancelled);
        }
        let answer = match received {
            Ok(result) => result.map_err(|_| Failure::Cancelled)??,
            Err(_) => {
                if let Some(id) = expected
                    && self.ingress.uninterrupted(version)
                {
                    self.table.lock().unwrap().timeout(Contact { id, addr });
                }
                return Err(Failure::Timeout);
            }
        };
        match method {
            Method::Find(_) if answer.nodes.is_none() => return Err(Failure::Rejected),
            Method::Get(_) if answer.nodes.is_none() && answer.values.is_none() => {
                return Err(Failure::Rejected);
            }
            _ => {}
        }
        if !self.allowed(addr) {
            return Err(Failure::Rejected);
        }
        self.table.lock().unwrap().success(Contact {
            id: answer.id,
            addr,
        });
        Ok(answer)
    }

    pub(super) async fn listen(&self, tokens: Tokens) {
        let mut store = Store::default();
        let mut inbound = Inbound::default();
        let mut buf = [0; wire::MAX_PACKET + 1];
        let cancel = &self.lease.cancel;
        loop {
            let received = tokio::select! {
                biased;
                _=cancel.cancelled()=>return,
                result=self.socket.recv_from(&mut buf)=>result,
            };
            let (n, source) = match received {
                Ok((n, SocketAddr::V4(a))) => (n, a),
                Ok(_) => continue,
                Err(e)
                    if matches!(
                        e.kind(),
                        std::io::ErrorKind::ConnectionReset
                            | std::io::ErrorKind::ConnectionRefused
                            | std::io::ErrorKind::Interrupted
                    ) =>
                {
                    continue;
                }
                Err(_) => return,
            };
            self.budget.sockets.dht.received(n);
            let Some(generation) = self.lease.generation() else {
                continue;
            };
            if !self.allowed(source) {
                continue;
            }
            let admitted = self
                .ingress
                .observe(
                    self.budget
                        .control_message(Direction::Download, n.max(1), cancel, || Ok(())),
                )
                .await;
            if admitted.is_err() {
                // 等待队列已满或报文超过本地配置，可能直接丢弃了有效应答。
                self.ingress.dropped();
                continue;
            }
            if self.lease.generation() != Some(generation) {
                continue;
            }
            let Some((tid, packet)) = wire::parse(&buf[..n], source.port()) else {
                continue;
            };
            match packet {
                Packet::Reply(answer) => self.receive(source, tid, Ok(answer)),
                Packet::Error => self.receive(source, tid, Err(Failure::Rejected)),
                Packet::Query {
                    id,
                    method,
                    read_only,
                } => {
                    if id == self.local.id || !inbound.admit(source) {
                        continue;
                    }
                    // 入站请求不构成可达性证明，只允许曾应答的节点更新活跃时间。
                    if !read_only {
                        self.table
                            .lock()
                            .unwrap()
                            .heard(Contact { id, addr: source });
                    }
                    let Some(response) = self.answer(&mut store, &tokens, source, tid, method)
                    else {
                        continue;
                    };
                    // 服务端不为单个请求长期积压等待，避免耗尽其它查询的接收窗口。
                    let _ = self
                        .ingress
                        .observe(timeout(
                            Duration::from_millis(100),
                            self.send(source, &response, generation, None),
                        ))
                        .await;
                }
            }
        }
    }

    fn answer(
        &self,
        store: &mut Store,
        tokens: &Tokens,
        source: Addr,
        tid: &[u8],
        method: Method,
    ) -> Option<Vec<u8>> {
        let mut reply = Answer {
            id: self.local.id,
            nodes: None,
            token: None,
            values: None,
        };
        match method {
            Method::Unknown => return Some(wire::error(tid, true)),
            Method::Ping => {}
            Method::Find(target) | Method::Get(target) => {
                if matches!(method, Method::Get(_)) {
                    reply.token = Some(tokens.issue(*source.ip(), target));
                    let mut peers = store.get(target).ok()?;
                    peers.retain(|&a| (self.settings.peer)(a.into()));
                    if !peers.is_empty() {
                        reply.values = Some(peers);
                    }
                }
                if reply.values.is_none() {
                    let mut nodes = self
                        .table
                        .lock()
                        .unwrap()
                        .nearest(target, Some(source), true);
                    nodes.retain(|n| self.allowed(n.addr));
                    reply.nodes = Some(nodes);
                }
            }
            Method::Announce {
                target,
                port,
                token,
            } => {
                let addr = Addr::new(*source.ip(), port);
                if !tokens.valid(*source.ip(), target, &token)
                    || !valid(addr)
                    || !(self.settings.peer)(addr.into())
                    || !store.insert(target, addr)
                {
                    return Some(wire::error(tid, false));
                }
            }
        }
        Some(reply.encode(tid))
    }
}
