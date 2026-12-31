//! 直接 UDP 与 Buddy 只交付短期邀请。只有调用方消费邀请时才准许对指定任务发起 TCP 回连。
use super::{Addr, Core, Id, PeerPolicy, Status, Tracking, VERSION, valid, wire::source::Kind};
use crate::{
    Error,
    ed2k::{Config, Ed2kError, Result, connect},
    network::{NetworkError, ipv4_scope},
};
use std::{
    collections::HashMap,
    net::{Ipv4Addr, SocketAddr},
    sync::Arc,
    time::Duration,
};
use tokio::{
    sync::mpsc,
    time::{Instant, timeout_at},
};
use tokio_util::sync::CancellationToken;

const QUIET: Duration = Duration::from_secs(60);
const MAX_HOSTS: usize = 1024;

pub(super) struct Hint {
    pub options: Option<u8>,
    pub address: Addr,
    pub user: Option<Id>,
    pub received: Instant,
}

struct Slot {
    owner: Arc<()>,
    file: Id,
    since: Instant,
    kind: Kind,
    until: Instant,
    stop: CancellationToken,
    tx: mpsc::Sender<Hint>,
    ready: bool,
}

impl Slot {
    fn active(&self) -> bool {
        !self.stop.is_cancelled() && Instant::now() < self.until && !self.tx.is_closed()
    }
}

#[derive(Default)]
pub(super) struct Inbox {
    generation: u64,
    current: Option<Slot>,
    recent: HashMap<Ipv4Addr, Instant>,
}

/// 单个 Kad 端口同时保留一个主动选择的回调服务。释放句柄会撤销未消费的邀请。
#[must_use]
pub struct CallbackListener<'a> {
    tracking: &'a Tracking,
    pub(super) stop: CancellationToken,
    pub(super) generation: u64,
    until: Instant,
    rx: mpsc::Receiver<Hint>,
}

impl Drop for CallbackListener<'_> {
    fn drop(&mut self) {
        self.stop.cancel();
    }
}

impl Tracking {
    /// 为已获准分享的文件开启直接 UDP 邀请接收。不会自动发布，只有独立 UDP 实证存在时才可据此发布。
    pub fn listen_callbacks(&self, until: Instant) -> Result<CallbackListener<'_>> {
        let core = self.node.core()?;
        self.listen(&core, Kind::Udp, until)
    }

    pub(super) fn listen(
        &self,
        core: &Core,
        kind: Kind,
        until: Instant,
    ) -> Result<CallbackListener<'_>> {
        if until <= Instant::now() {
            return Err(Ed2kError::Timeout);
        }
        let stop = core
            .lease
            .file_round(self.task.id, true)?
            .cancel
            .child_token();
        let (tx, rx) = mpsc::channel(4);
        let mut inbox = core.invitations.lock().unwrap();
        if inbox.current.as_ref().is_some_and(Slot::active) {
            return Err(Error::Busy.into());
        }
        let generation = inbox.generation.checked_add(1).ok_or(Error::IdExhausted)?;
        inbox.generation = generation;
        inbox.current = Some(Slot {
            owner: self.owner.clone(),
            file: self.task.file.hash,
            kind,
            until,
            since: Instant::now(),
            stop: stop.clone(),
            tx,
            ready: kind == Kind::Udp,
        });
        drop(inbox);
        core.network.wake_discovery();
        Ok(CallbackListener {
            tracking: self,
            stop,
            generation,
            until,
            rx,
        })
    }

    pub(super) fn publication(&self, core: &Core) -> Result<(Kind, u64)> {
        if core.lease.reachable(self.user, core.local.tcp_port, None) {
            return Ok((Kind::Direct, 0));
        }
        let (kind, generation) = {
            let inbox = core.invitations.lock().unwrap();
            let slot = inbox
                .current
                .as_ref()
                .filter(|s| Arc::ptr_eq(&s.owner, &self.owner))
                .ok_or(Ed2kError::Capability)?;
            (slot.kind, inbox.generation)
        };
        if !core.publishable(self.task.file.hash, kind, generation, self.user, None) {
            return Err(Ed2kError::Capability);
        }
        Ok((kind, generation))
    }
}

impl Core {
    pub(super) fn publishable(
        &self,
        file: Id,
        kind: Kind,
        generation: u64,
        user: Id,
        remote: Option<Ipv4Addr>,
    ) -> bool {
        let same_scope = |ip| remote.is_none_or(|r| ipv4_scope(ip) == ipv4_scope(r));
        match kind {
            Kind::Direct => return self.lease.reachable(user, self.local.tcp_port, remote),
            Kind::Udp => {
                if !matches!(self.probes.snapshot().udp,Status::Reachable(proof)
                    if same_scope(proof.witness) && proof.port==self.local.address.port())
                {
                    return false;
                }
            }
            Kind::Buddy { via, .. } => {
                if !same_scope(*via.ip()) || !self.allowed(via) {
                    return false;
                }
            }
        }
        let inbox = self.invitations.lock().unwrap();
        inbox.generation == generation
            && inbox
                .current
                .as_ref()
                .is_some_and(|s| s.file == file && s.kind == kind && s.ready && s.active())
    }

    pub(super) fn buddy_ready(&self, generation: u64) -> Result<mpsc::Sender<Hint>> {
        let mut inbox = self.invitations.lock().unwrap();
        if generation != inbox.generation {
            return Err(Ed2kError::Cancelled);
        }
        let slot = inbox
            .current
            .as_mut()
            .filter(|s| s.active())
            .ok_or(Ed2kError::Cancelled)?;
        slot.ready = true;
        let tx = slot.tx.clone();
        drop(inbox);
        self.network.wake_discovery();
        Ok(tx)
    }

    pub(super) fn direct_invitation(&self, source: Addr, received: Instant, bytes: &[u8]) {
        let mut inbox = self.invitations.lock().unwrap();
        if !inbox
            .current
            .as_ref()
            .is_some_and(|s| s.kind == Kind::Udp && s.active() && s.since <= received)
        {
            return;
        }
        let ip = *source.ip();
        if inbox.recent.get(&ip).is_some_and(|until| *until > received) {
            return;
        }
        if inbox.recent.len() >= MAX_HOSTS {
            inbox.recent.retain(|_, until| *until > received);
            if inbox.recent.len() >= MAX_HOSTS {
                return;
            }
        }
        // 截断报文也消耗本地址的冷却，不允许借短包紧密重试。
        inbox.recent.insert(ip, received + QUIET);
        let Ok(data) = <&[u8; 19]>::try_from(bytes) else {
            return;
        };
        let address = Addr::new(ip, u16::from_le_bytes([data[0], data[1]]));
        let mut user = [0; 16];
        user.copy_from_slice(&data[2..18]);
        if !valid(address) || user == [0; 16] || !crate::ed2k::obfuscation::valid_flags(data[18]) {
            return;
        }
        if let Some(slot) = &inbox.current {
            let _ = slot.tx.try_send(Hint {
                address,
                user: Some(user),
                options: Some(data[18]),
                received,
            });
        }
    }
}

pub(in crate::ed2k) struct Reply {
    pub(in crate::ed2k) options: Option<u8>,
    pub(super) address: Addr,
    pub(super) allow: PeerPolicy,
    pub(super) stop: CancellationToken,
    pub(super) until: Instant,
    pub(super) udp: u16,
}
impl Reply {
    pub(in crate::ed2k) fn valid(&self, addr: SocketAddr) -> bool {
        addr == SocketAddr::V4(self.address)
            && (self.allow)(self.address)
            && !self.stop.is_cancelled()
            && self.until > Instant::now()
    }
    pub(in crate::ed2k) fn kad(&self) -> (u16, u8) {
        (self.udp, VERSION)
    }
}

/// 一个需要上层批准的短期邀请。Buddy 的标准转发格式没有请求者用户哈希。
#[must_use]
pub struct CallbackOffer<'a> {
    tracking: &'a Tracking,
    reply: Reply,
    user: Option<Id>,
}

impl<'a> CallbackListener<'a> {
    /// 等待下一条有效邀请。单次等待超时不关闭服务，过期或已撤权的邀请不可使用。
    pub async fn next(&mut self, deadline: Instant) -> Result<CallbackOffer<'a>> {
        loop {
            let hint = tokio::select! {
                biased;
                _=self.stop.cancelled()=>return Err(Ed2kError::Cancelled),
                _=tokio::time::sleep_until(deadline.min(self.until))=>return Err(Ed2kError::Timeout),
                hint=self.rx.recv()=>hint.ok_or(Ed2kError::Cancelled)?,
            };
            let reply = Reply {
                options: hint.options,
                address: hint.address,
                allow: self.tracking.allow.clone(),
                stop: self.stop.clone(),
                until: self.until.min(hint.received + QUIET),
                udp: self.tracking.node.local_addr().port(),
            };
            if hint.user != Some(self.tracking.user) && reply.valid(hint.address.into()) {
                return Ok(CallbackOffer {
                    tracking: self.tracking,
                    reply,
                    user: hint.user,
                });
            }
        }
    }
}

impl CallbackOffer<'_> {
    /// 实际要连接的 TCP 地址。
    pub fn address(&self) -> Addr {
        self.reply.address
    }
    /// 直接 UDP 请求包含的用户声明。未提供时返回 None。
    pub fn user(&self) -> Option<Id> {
        self.user
    }

    /// 消费一次邀请，依照原任务的分享策略和已验证分片提供数据。
    pub async fn serve(self, mut config: Config, deadline: Instant) -> Result<()> {
        if config.user_hash != self.tracking.user
            || config.port.get() != self.tracking.node.0.local.tcp_port
        {
            return Err(Error::Conflict.into());
        }
        if let Some(user) = self.user {
            if config.expected_user.is_some_and(|h| h != user) {
                return Err(Ed2kError::Handshake);
            }
            config.expected_user = Some(user);
        }
        let addr = self.address().into();
        if !self.reply.valid(addr) {
            return Err(NetworkError::Policy.into());
        }
        let task = &self.tracking.task;
        let epoch = task.h.network().epoch();
        let until = deadline.min(self.reply.until);
        let stop = self.reply.stop.clone();
        let open = task.open_reply(config, addr, connect::Reply::Kad(self.reply), epoch, until);
        let conn = tokio::select! {
            biased;
            _=stop.cancelled()=>return Err(Ed2kError::Cancelled),
            r=timeout_at(until,open)=>r.map_err(|_|Ed2kError::Timeout)??,
        };
        timeout_at(
            deadline,
            task.run_peer(config, deadline.into(), conn, epoch, None),
        )
        .await
        .map_err(|_| Ed2kError::Timeout)?
    }
}
