//! Low ID 只在上层等待时接收邀请。0x35 不含文件标识，不能据此选任务或自动建立连接。
use super::{Catalog, Session, Tracking, catalog::Index};
use crate::{
    Error, TaskId,
    ed2k::{Config, Ed2kError, Hash, PeerPolicy, Result, sources},
    network::{NetworkError, ipv4_scope},
};
use std::{
    net::{SocketAddr, SocketAddrV4},
    sync::Arc,
};
use tokio::{
    sync::oneshot,
    time::{Instant, timeout_at},
};
use tokio_util::sync::CancellationToken;

#[derive(Default)]
pub(super) struct Invitations {
    generation: Arc<()>,
    waiting: Option<Waiter>,
}

struct Waiter {
    token: Arc<()>,
    since: Instant,
    tx: oneshot::Sender<(SocketAddrV4, Option<Hash>, Option<u8>)>,
}

impl Invitations {
    pub fn deliver(
        &mut self,
        started: Instant,
        addr: SocketAddrV4,
        user: Option<Hash>,
        options: Option<u8>,
    ) {
        if self.waiting.as_ref().is_some_and(|w| started >= w.since)
            && let Some(w) = self.waiting.take()
        {
            let _ = w.tx.send((addr, user, options));
        }
    }
}

struct Registration<'a>(&'a Catalog, Arc<()>);
impl Drop for Registration<'_> {
    fn drop(&mut self) {
        let mut index = self.0.index.lock().unwrap();
        let waiting = &mut index.invitations.waiting;
        if waiting
            .as_ref()
            .is_some_and(|w| Arc::ptr_eq(&w.token, &self.1))
        {
            *waiting = None;
        }
    }
}

fn grant(index: &Index, hash: Hash, task: TaskId) -> Option<&Arc<()>> {
    index
        .files
        .get(&hash)?
        .members
        .iter()
        .find(|m| m.id == task)?
        .share_grant
        .as_ref()
}

struct Access {
    catalog: Arc<Catalog>,
    cancel: CancellationToken,
    hash: Hash,
    task: TaskId,
    grant: Arc<()>,
    generation: Arc<()>,
    session: Session,
    allow: PeerPolicy,
}

impl Access {
    fn valid(&self) -> bool {
        let index = self.catalog.index.lock().unwrap();
        !self.cancel.is_cancelled()
            && Arc::ptr_eq(&index.invitations.generation, &self.generation)
            && grant(&index, self.hash, self.task).is_some_and(|g| Arc::ptr_eq(g, &self.grant))
    }

    async fn revoked(&self) {
        let mut changed = self.catalog.changed.subscribe();
        loop {
            changed.borrow_and_update();
            if !self.valid() {
                return;
            }
            tokio::select! {
                _ = self.cancel.cancelled() => return,
                _ = changed.changed() => (),
            }
        }
    }
}

pub(in crate::ed2k) struct Reply {
    pub(in crate::ed2k) options: Option<u8>,
    access: Arc<Access>,
    address: SocketAddrV4,
    until: Instant,
}

impl Reply {
    pub(in crate::ed2k) fn session(&self) -> Session {
        self.access.session
    }

    pub(in crate::ed2k) fn valid(&self, addr: SocketAddr) -> bool {
        addr == SocketAddr::V4(self.address)
            && (self.access.allow)(self.address)
            && self.until > Instant::now()
            && self.access.valid()
    }
}

/// 一次同服回连提示。服务器不提供文件哈希，调用方决定是否只为当前任务提供服务。
#[must_use]
pub struct CallbackOffer<'a> {
    tracking: &'a Tracking,
    reply: Reply,
    user: Option<Hash>,
}

impl Tracking {
    /// 本机为 Low ID 且本任务允许分享时，等待下一条邀请。每个客户端同时只有一个等待者。
    /// 未登记时丢弃邀请。截止时间也约束接受邀请后完成握手的时间。
    pub async fn wait_callback(&self, deadline: Instant) -> Result<CallbackOffer<'_>> {
        if deadline <= Instant::now() {
            return Err(Ed2kError::Timeout);
        }
        let (tx, rx) = oneshot::channel();
        let token = Arc::new(());
        let hash = self.task.file.hash;
        let task = self.task.id;
        let access = {
            let mut index = self.catalog.index.lock().unwrap();
            let session = index
                .session
                .filter(|s| s.low_id())
                .ok_or(NetworkError::Policy)?;
            let grant = grant(&index, hash, task)
                .ok_or(NetworkError::Policy)?
                .clone();
            if index.invitations.waiting.is_some() {
                return Err(Error::Busy.into());
            }
            index.invitations.waiting = Some(Waiter {
                token: token.clone(),
                since: Instant::now(),
                tx,
            });
            Arc::new(Access {
                catalog: self.catalog.clone(),
                cancel: self.cancel.clone(),
                hash,
                task,
                grant,
                generation: index.invitations.generation.clone(),
                session,
                allow: self.allow.clone(),
            })
        };
        let _guard = Registration(&self.catalog, token);
        let (address, user, options) = tokio::select! {
            biased;
            _ = access.revoked() => return Err(Ed2kError::Cancelled),
            _ = tokio::time::sleep_until(deadline) => return Err(Ed2kError::Timeout),
            result = rx => result.map_err(|_| Ed2kError::Cancelled)?,
        };
        let server = access.session.server;
        let reply = Reply {
            options,
            access,
            address,
            until: deadline,
        };
        if !sources::valid(address)
            || address == server
            || address == reply.access.session.remote
            || ipv4_scope(*address.ip()) != ipv4_scope(*server.ip())
            || user == Some(self.catalog.user)
            || !reply.valid(address.into())
        {
            return Err(NetworkError::Policy.into());
        }
        Ok(CallbackOffer {
            tracking: self,
            reply,
            user,
        })
    }
}

impl CallbackOffer<'_> {
    /// Server 声明的目标，仅供本次审批。
    pub fn address(&self) -> SocketAddrV4 {
        self.reply.address
    }

    /// 扩展邀请携带的未认证用户，基础邀请为空。
    pub fn user(&self) -> Option<Hash> {
        self.user
    }

    /// 消费邀请。再次检查会话、地址和分享权限后回连，仅服务等待时绑定的文件。
    /// 邀请及配置同时指定用户时两者必须一致。deadline 覆盖传输。
    pub async fn serve(self, mut config: Config, deadline: Instant) -> Result<()> {
        self.tracking.identity(config)?;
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
        let access = self.reply.access.clone();
        let epoch = task.h.network().epoch();
        let until = deadline.min(self.reply.until);
        let connection = tokio::select! {
            biased;
            _ = access.revoked() => return Err(Ed2kError::Cancelled),
            result = timeout_at(until, task.open_reply(config, addr, crate::ed2k::connect::Reply::Server(self.reply), epoch, until)) =>
                result.map_err(|_| Ed2kError::Timeout)??,
        };
        timeout_at(
            deadline,
            task.run_peer(config, deadline.into(), connection, epoch, None),
        )
        .await
        .map_err(|_| Ed2kError::Timeout)?
    }
}
