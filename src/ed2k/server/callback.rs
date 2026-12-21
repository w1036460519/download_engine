//! High ID 请求同服 Low ID 回连。服务器只转达四字节 ID，不会回显本地的尝试编号。
use super::{Catalog, Endpoint, Peer, Session, Tracking, catalog::Index};
use crate::ed2k::inbound::Pending;
use crate::{
    Error, TaskId,
    ed2k::{Config, Ed2kError, Hash, Result, callback, hello, sources},
    network::{AttemptId, CallbackAttempt, ChannelLease, NetworkError, Path, Route},
};
use std::{
    collections::HashMap,
    io,
    net::{SocketAddr, SocketAddrV4},
    sync::{Arc, OnceLock},
};
use tokio::{
    net::TcpStream,
    time::{Instant, timeout_at},
};
use tokio_util::sync::CancellationToken;

#[derive(Default)]
pub(super) struct Requests {
    active: HashMap<u32, Arc<Request>>,
    // 跨文件、重登保留已发请求的静默期，不因本地取消而允许立即重发。
    recent: callback::Cooldown<(SocketAddrV4, u32)>,
}

pub(super) struct Request {
    pub id: u32,
    session: Session,
    task: TaskId,
    hash: Hash,
    peer: Peer,
    until: Instant,
    cancel: CancellationToken,
    sent: OnceLock<()>,
}

impl Requests {
    pub fn reset(&mut self) {
        self.active.clear();
    }

    fn check(&mut self, server: SocketAddrV4, id: u32) -> Result<()> {
        if self.active.contains_key(&id) {
            return Err(Error::Busy.into());
        }
        self.recent.check((server, id), self.active.len())
    }

    pub fn next(&self, index: &Index) -> Option<Arc<Request>> {
        self.active
            .values()
            .find(|r| r.sent.get().is_none() && r.valid(index))
            .cloned()
    }

    pub fn sent(&mut self, request: &Request, now: Instant) {
        self.recent.sent((request.session.server, request.id), now);
        let _ = request.sent.set(());
    }
}

impl Request {
    pub fn valid(&self, index: &Index) -> bool {
        self.until > Instant::now()
            && !self.cancel.is_cancelled()
            && index
                .callbacks
                .active
                .get(&self.id)
                .is_some_and(|r| std::ptr::eq(r.as_ref(), self))
            && self.peer.authorized(index, self.hash, self.task)
    }

    fn check(&self, catalog: &Catalog) -> Result<()> {
        if Instant::now() >= self.until {
            return Err(Ed2kError::Timeout);
        }
        if !self.valid(&catalog.index.lock().unwrap()) {
            return Err(Ed2kError::Cancelled);
        }
        Ok(())
    }

    // 订阅先于检查，避免在发送完成或撤权与开始等待之间漏掉一次变更。
    async fn wait(&self, catalog: &Catalog, sent: bool) -> Result<()> {
        let mut changed = catalog.changed.subscribe();
        loop {
            changed.borrow_and_update();
            self.check(catalog)?;
            if sent && self.sent.get().is_some() {
                return Ok(());
            }
            changed.changed().await.map_err(|_| Ed2kError::Cancelled)?;
        }
    }
}

fn route(session: Session) -> Route {
    Route {
        path: Path::ServerCallback,
        address: session.remote.into(),
    }
}

struct Registration<'a> {
    tracking: &'a Tracking,
    request: Arc<Request>,
}

impl Drop for Registration<'_> {
    fn drop(&mut self) {
        let catalog = &self.tracking.catalog;
        let mut index = catalog.index.lock().unwrap();
        let active = &mut index.callbacks.active;
        if active
            .get(&self.request.id)
            .is_some_and(|r| Arc::ptr_eq(r, &self.request))
        {
            active.remove(&self.request.id);
            catalog.changed.send_replace(());
        }
    }
}

impl Registration<'_> {
    async fn accept(
        &self,
        config: Config,
        main: &ChannelLease,
        attempt: &CallbackAttempt,
        incoming: impl Future<Output = io::Result<Pending>>,
    ) -> Result<(crate::ed2k::obfuscation::Socket, hello::Capabilities)> {
        let request = &self.request;
        let catalog = &self.tracking.catalog;
        request.wait(catalog, true).await?;
        let stream = incoming.await?;
        let SocketAddr::V4(remote) = stream.socket.tcp().peer_addr()? else {
            return Err(NetworkError::Policy.into());
        };
        let Endpoint::LowId { port, .. } = request.peer.endpoint() else {
            return Err(Ed2kError::Handshake);
        };
        let advertised = SocketAddrV4::new(*remote.ip(), port);
        if stream.socket.tcp().local_addr()?.port() != config.port.get()
            || !sources::valid(advertised)
        {
            return Err(NetworkError::Policy.into());
        }
        let authorize = || {
            if !(self.tracking.allow)(remote) || !(self.tracking.allow)(advertised) {
                return Err(NetworkError::Policy.into());
            }
            request.check(catalog)
        };
        authorize()?;
        let h = &self.tracking.task.h;
        let permit = h.network().inbound(remote.into(), Some(attempt.id()))?;
        let revoked = permit.cancellation();
        let mut stream = stream;
        let bw = h.bandwidth();
        let caps = tokio::select! {
            biased;
            _ = revoked.cancelled() => return Err(Ed2kError::Cancelled),
            result = hello::accept_callback(&mut stream, &bw, config, hello::Callback::Server(request.session,
                request.peer.endpoint()), hello::Features::files(&self.tracking.task, config, false), authorize) => result?,
        };
        authorize()?;
        let index = catalog.index.lock().unwrap();
        if !request.valid(&index) || main.is_cancelled() {
            return Err(Ed2kError::Cancelled);
        }
        callback::commit(permit, main, route(request.session))?;
        Ok((stream.socket, caps))
    }
}

impl Tracking {
    fn check_low(&self, peer: &Peer, server: SocketAddrV4, id: u32) -> Result<Session> {
        let mut index = self.catalog.index.lock().unwrap();
        if self.cancel.is_cancelled() || !peer.authorized(&index, self.task.file.hash, self.task.id)
        {
            return Err(NetworkError::Policy.into());
        }
        let session = index
            .session
            .filter(|s| s.server == server)
            .ok_or(NetworkError::Stale)?;
        if session.low_id() {
            return Err(Ed2kError::BothLowId);
        }
        index.callbacks.check(server, id)?;
        Ok(session)
    }

    fn enqueue(
        &self,
        peer: &Peer,
        session: Session,
        id: u32,
        attempt: &CallbackAttempt,
    ) -> Result<Registration<'_>> {
        let request = Arc::new(Request {
            id,
            peer: peer.clone(),
            hash: self.task.file.hash,
            task: self.task.id,
            session,
            cancel: attempt.cancellation(),
            until: attempt.deadline(),
            sent: OnceLock::new(),
        });
        let mut index = self.catalog.index.lock().unwrap();
        if !index
            .session
            .is_some_and(|s| s.id == session.id && s.generation == session.generation)
            || !peer.authorized(&index, request.hash, request.task)
            || self.cancel.is_cancelled()
            || request.cancel.is_cancelled()
        {
            return Err(Ed2kError::Cancelled);
        }
        index.callbacks.check(session.server, id)?;
        index.callbacks.active.insert(id, request.clone());
        self.catalog.changed.send_replace(());
        Ok(Registration {
            tracking: self,
            request,
        })
    }

    /// 请求一条同服 Low ID 下载路径。请求完整写出后开始等待上层监听器提供的一个新连接。
    /// 传入本次尝试的新连接，已读过 Hello 的套接字不可用。整个传输受 deadline 约束。
    /// 双 Low ID 返回 BothLowId。取消或超时释放名额，已发请求的短期重试返回 RetryAt。
    pub async fn callback(
        &self,
        peer: &Peer,
        config: Config,
        deadline: Instant,
        incoming: impl Future<Output = io::Result<TcpStream>>,
    ) -> Result<()> {
        self.callback_via(peer, config, deadline, |_| async {
            incoming.await.map(Pending::raw)
        })
        .await
    }

    pub(crate) async fn callback_via<F: Future<Output = io::Result<Pending>>>(
        &self,
        peer: &Peer,
        config: Config,
        deadline: Instant,
        incoming: impl FnOnce(AttemptId) -> F,
    ) -> Result<()> {
        self.identity(config)?;
        if deadline <= Instant::now() {
            return Err(Ed2kError::Timeout);
        }
        let Endpoint::LowId { server, id, .. } = peer.endpoint() else {
            return Err(Ed2kError::Capability);
        };
        let session = self.check_low(peer, server, id)?;
        let mut config = config;
        if let Some(user) = peer.user_hash() {
            if config.expected_user.is_some_and(|u| u != user) {
                return Err(Ed2kError::Handshake);
            }
            config.expected_user = Some(user);
        }
        if peer.crypt_options().is_some_and(|flags| flags & 4 != 0) {
            if config.crypt == super::PeerCrypt::Disabled {
                return Err(Ed2kError::Capability);
            }
            config.crypt = super::PeerCrypt::Required;
        }
        let epoch = self.task.h.network().epoch();
        let until = deadline.min(Instant::now() + config.idle_timeout);
        let (link, attempt) = callback::reserve(
            &self.task,
            route(session),
            u64::from(id),
            epoch,
            deadline,
            until,
        )
        .await?;
        let registration = self.enqueue(peer, session, id, &attempt)?;
        let request = &registration.request;
        let result = tokio::select! {
            biased;
            _ = link.main.cancelled() => Err(Ed2kError::Cancelled),
            _ = request.cancel.cancelled() => Err(Ed2kError::Cancelled),
            _ = self.cancel.cancelled() => Err(Ed2kError::Cancelled),
            _ = tokio::time::sleep_until(request.until) => Err(Ed2kError::Timeout),
            _ = request.wait(&self.catalog, false) => Err(Ed2kError::Cancelled),
            result = registration.accept(config, &link.main, &attempt, incoming(attempt.id())) => result,
        };
        let (stream, caps) = callback::finish(attempt, request.sent.get().is_some(), result)?;
        // 保留登记直到本轮文件会话结束，同一 Low ID 不会同时为两个文件申请回连。
        timeout_at(
            deadline,
            self.task
                .run_peer(config, deadline, (link, stream, caps), epoch, None),
        )
        .await
        .map_err(|_| Ed2kError::Timeout)?
    }
}
