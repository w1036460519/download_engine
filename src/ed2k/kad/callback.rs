//! 从文件索引得到的回调能力。直接 UDP 和 Buddy 都只负责信令，文件在回连的 TCP 上传输。
use super::{
    Addr, Core, Id, PeerPolicy, Tracking, VERSION,
    wire::{
        self,
        source::{Kind, Record},
    },
};
use crate::ed2k::inbound::Pending as Inbound;
use crate::{
    Direction, Error,
    ed2k::{Config, Ed2kError, Result, callback, hello},
    network::{AttemptId, CallbackAttempt, KadRound, NetworkError, Path, Route, direct::Link},
};
use std::{
    collections::HashMap,
    io,
    net::SocketAddr,
    sync::{Arc, Mutex},
};
use tokio::{
    net::TcpStream,
    time::{Instant, timeout_at},
};
use tokio_util::sync::CancellationToken;

/// 只可用于原查源任务的回调。目标可能是代转信令的 Buddy，不提供直连授权。
#[derive(Clone)]
pub struct Callback {
    record: Record,
    owner: Arc<()>,
    grant: CancellationToken,
    until: Instant,
}

impl Callback {
    /// 经索引声明的预期用户，仍须通过 TCP Hello 核对。
    pub fn user_hash(&self) -> Id {
        self.record.user
    }

    /// 期待回连的来源 IP 与声明的 TCP 监听端口，不能按此地址拨号。
    pub fn peer(&self) -> Addr {
        self.record.address
    }

    /// 信令的实际 UDP 目标。
    pub fn target(&self) -> Addr {
        match self.record.kind {
            Kind::Buddy { via, .. } => via,
            _ => Addr::new(*self.peer().ip(), self.record.udp),
        }
    }

    /// 标准直接 UDP 或 Buddy 回调。
    pub fn path(&self) -> Path {
        if matches!(self.record.kind, Kind::Buddy { .. }) {
            Path::Buddy
        } else {
            Path::UdpCallback
        }
    }

    fn route(&self) -> Route {
        Route {
            path: self.path(),
            address: self.target().into(),
        }
    }

    pub(super) fn allowed(&self, core: &Core, allow: &PeerPolicy) -> bool {
        !self.grant.is_cancelled()
            && Instant::now() < self.until
            && core.allowed(self.target())
            && allow(self.target())
            && allow(self.peer())
    }

    pub(super) fn collect(
        out: &mut Vec<Self>,
        core: &Core,
        record: Record,
        owner: &Arc<()>,
        round: &KadRound,
        allow: &PeerPolicy,
        until: Instant,
    ) {
        let c = Self {
            record,
            owner: owner.clone(),
            grant: round.cancel.clone(),
            until,
        };
        if c.allowed(core, allow)
            && !out.iter().any(|p| {
                p.path() == c.path() && (p.peer() == c.peer() || p.user_hash() == c.user_hash())
            })
        {
            out.push(c);
        }
    }

    fn encode(&self, cfg: Config, file: Id) -> Vec<u8> {
        let mut bytes = Vec::with_capacity(36);
        if let Kind::Buddy { wire_id, .. } = self.record.kind {
            bytes.extend([0xe4, 0x52]);
            bytes.extend(wire_id);
            wire::put_id(&mut bytes, file);
            bytes.extend(cfg.port.get().to_le_bytes());
        } else {
            bytes.extend([0xc5, 0x95]);
            bytes.extend(cfg.port.get().to_le_bytes());
            bytes.extend(cfg.user_hash);
            bytes.push(cfg.crypt.flags()); // 只通告混淆选项，禁止形成循环回调
        }
        bytes
    }
}

#[derive(Default)]
pub(super) struct Book {
    active: HashMap<Id, Addr>,
    recent: callback::Cooldown<(Id, Path)>,
}

struct Registration {
    book: Arc<Mutex<Book>>,
    user: Id,
}
impl Drop for Registration {
    fn drop(&mut self) {
        self.book.lock().unwrap().active.remove(&self.user);
    }
}

impl Core {
    // 协议不回显本地尝试编号，不能同时发出两条无法区分的请求。
    fn claim_callback(&self, c: &Callback) -> Result<Registration> {
        let mut book = self.callbacks.lock().unwrap();
        let user = c.user_hash();
        if book.active.contains_key(&user) || book.active.values().any(|a| *a == c.peer()) {
            return Err(Error::Busy.into());
        }
        let active = book.active.len();
        book.recent.check((user, c.path()), active)?;
        book.active.insert(user, c.peer());
        Ok(Registration {
            book: self.callbacks.clone(),
            user,
        })
    }
}

struct Pending<'a> {
    tracking: &'a Tracking,
    candidate: &'a Callback,
    core: &'a Core,
    config: Config,
}

impl Pending<'_> {
    fn authorize(&self) -> Result<()> {
        let c = self.candidate;
        if !c.allowed(self.core, &self.tracking.allow) {
            return Err(NetworkError::Policy.into());
        }
        if !self.core.lease.reachable(
            self.config.user_hash,
            self.config.port.get(),
            Some(*c.peer().ip()),
        ) {
            return Err(Ed2kError::Capability);
        }
        Ok(())
    }

    async fn send(&self, attempt: &CallbackAttempt) -> Result<()> {
        let c = self.candidate;
        let core = self.core;
        let bytes = c.encode(self.config, self.tracking.task.file.hash);
        core.socket.writable().await?;
        let result = core
            .budget
            .control_message(Direction::Upload, bytes.len(), &c.grant, || {
                self.authorize()
                    .map_err(|_| io::ErrorKind::PermissionDenied)?;
                core.probes.transmit(c.target(), None, || {
                    core.lease.send_callback(
                        attempt.id(),
                        &c.grant,
                        &core.socket,
                        c.target().into(),
                        &bytes,
                    )
                })
            })
            .await;
        match result {
            Err(e) if e.kind() == io::ErrorKind::PermissionDenied => {
                return Err(NetworkError::Policy.into());
            }
            other => other?,
        }
        core.callbacks
            .lock()
            .unwrap()
            .recent
            .sent((c.user_hash(), c.path()), Instant::now());
        Ok(())
    }

    async fn accept(
        &self,
        link: &Link,
        attempt: &CallbackAttempt,
        stream: Inbound,
    ) -> Result<(crate::ed2k::obfuscation::Socket, hello::Capabilities)> {
        let c = self.candidate;
        let SocketAddr::V4(remote) = stream.socket.tcp().peer_addr()? else {
            return Err(NetworkError::Policy.into());
        };
        let authorize = || {
            if remote.ip() != c.peer().ip() || !(self.tracking.allow)(remote) {
                return Err(NetworkError::Policy.into());
            }
            self.authorize()
        };
        if stream.socket.tcp().local_addr()?.port() != self.config.port.get() {
            return Err(NetworkError::Policy.into());
        }
        authorize()?;
        let permit = self
            .core
            .network
            .inbound(remote.into(), Some(attempt.id()))?;
        let revoked = permit.cancellation();
        let mut stream = stream;
        let expected = hello::Callback::Kad {
            tcp: c.peer().port(),
            local_udp: self.core.local.address.port(),
            version: VERSION,
        };
        let caps = tokio::select! {
            biased;
            _=revoked.cancelled()=>return Err(Ed2kError::Cancelled),
            r=hello::accept_callback(&mut stream,&self.core.budget,self.config,expected,hello::Features::files(&self.tracking.task, self.config, false),authorize)=>r?,
        };
        authorize()?;
        callback::commit(permit, &link.main, c.route())?;
        Ok((stream.socket, caps))
    }
}

impl Tracking {
    /// 通过一条 Kad 候选请求回连。需要在同一地址范围观察到本机 TCP 入站握手。
    /// 发送成功后才等待监听器交付一个未读 Hello 的连接。同 Peer 同时只允许一次尝试。
    /// 路径失败后调用方可以选择同一份报告中的其他路径。截止时间覆盖文件传输。
    pub async fn callback(
        &self,
        c: &Callback,
        config: Config,
        deadline: Instant,
        incoming: impl Future<Output = io::Result<TcpStream>>,
    ) -> Result<()> {
        self.callback_via(c, config, deadline, |_| async {
            incoming.await.map(Inbound::raw)
        })
        .await
    }

    pub(crate) async fn callback_via<F: Future<Output = io::Result<Inbound>>>(
        &self,
        c: &Callback,
        mut config: Config,
        deadline: Instant,
        incoming: impl FnOnce(AttemptId) -> F,
    ) -> Result<()> {
        if !Arc::ptr_eq(&self.owner, &c.owner)
            || config.user_hash != self.user
            || config.port.get() != self.node.0.local.tcp_port
            || config.expected_user.is_some_and(|u| u != c.user_hash())
        {
            return Err(Error::Conflict.into());
        }
        if config.idle_timeout.is_zero() {
            return Err(Error::InvalidInput.into());
        }
        let now = Instant::now();
        if now >= deadline {
            return Err(Ed2kError::Timeout);
        }
        let until = now
            .checked_add(config.idle_timeout)
            .ok_or(Error::InvalidInput)?
            .min(deadline)
            .min(c.until);
        if c.record.options & 4 != 0 {
            if config.crypt == crate::ed2k::PeerCrypt::Disabled {
                return Err(Ed2kError::Capability);
            }
            config.crypt = crate::ed2k::PeerCrypt::Required;
        }
        config.expected_user = Some(c.user_hash());
        let core = self.node.core()?;
        let pending = Pending {
            core: &core,
            tracking: self,
            candidate: c,
            config,
        };
        pending.authorize()?;
        let _registration = core.claim_callback(c)?;
        let epoch = core.network.epoch();
        let scope = (u64::from(u32::from(*c.peer().ip())) << 16) | u64::from(c.peer().port());
        let (link, attempt) =
            callback::reserve(&self.task, c.route(), scope, epoch, deadline, until).await?;
        let stop = attempt.cancellation();
        let mut sent = false;
        let result = tokio::select! {
            biased;
            _=link.main.cancelled()=>Err(Ed2kError::Cancelled),
            _=stop.cancelled()=>Err(Ed2kError::Cancelled),
            _=c.grant.cancelled()=>Err(Ed2kError::Cancelled),
            _=tokio::time::sleep_until(attempt.deadline())=>Err(Ed2kError::Timeout),
            r=async {
                pending.send(&attempt).await?;
                sent=true;
                pending.accept(&link,&attempt,incoming(attempt.id()).await?).await
            }=>r,
        };
        let (stream, caps) = callback::finish(attempt, sent, result)?;
        drop(core);
        timeout_at(
            deadline,
            self.task
                .run_peer(config, deadline, (link, stream, caps), epoch, None),
        )
        .await
        .map_err(|_| Ed2kError::Timeout)?
    }
}
