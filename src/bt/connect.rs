//! 握手只选择当前连接的协议版本。任务身份始终绑定完整的元数据摘要。
use super::{BtError, Config, Result, Task, UtpEndpoint, mse, session};
pub(super) use crate::network::direct::Link;
use crate::{
    Bandwidth,
    Direction::{Download, Upload},
    network::{
        Endpoint, Failure, NetworkError, Path, Registration,
        direct::{Protocol, Stream, Target},
    },
};
use std::{io, net::SocketAddr};
use tokio::{
    net::TcpStream,
    time::{Instant, timeout_at},
};

/// 只转交已验证元数据的 TCP 流。旧的磁链许可必须先释放，正文重新经过来源和容量检查。
pub(crate) struct Handoff {
    task: crate::TaskId,
    identity: super::InfoHash,
    pub(crate) address: SocketAddr,
    local: Option<SocketAddr>,
    epoch: u64,
    pub(crate) expires: Instant,
    wire: std::sync::Mutex<Option<session::Established>>,
}
impl Handoff {
    pub(super) fn new(
        task: crate::TaskId,
        identity: super::InfoHash,
        address: SocketAddr,
        epoch: u64,
        local: Option<SocketAddr>,
        wire: session::Established,
    ) -> Box<Self> {
        Box::new(Self {
            task,
            identity,
            address,
            local,
            epoch,
            expires: Instant::now() + std::time::Duration::from_secs(5),
            wire: std::sync::Mutex::new(Some(wire)),
        })
    }
    pub(super) async fn resume(
        self: Box<Self>,
        task: &Task,
        config: Config,
        mut origin: super::discovery::Origin<'_>,
        deadline: Instant,
    ) -> Result<()> {
        if task.id != self.task
            || self.identity != task.torrent().identity()
            || self.epoch != origin.epoch
            || task.torrent().is_private()
        {
            return Err(BtError::Cancelled);
        }
        let activity = origin.activity.clone().ok_or(BtError::Cancelled)?;
        let address = self.address;
        let local = self.local;
        let target = Target {
            address,
            stream: None,
            direction: Download,
            endpoint: Endpoint::Bt {
                swarm: task.torrent().content_digest,
                verified: None,
            },
            epoch: self.epoch,
            deadline: deadline.min(self.expires),
            idle: config.idle_timeout,
        };
        let (link, wire, ()) = tokio::select! {
            biased;
            _=origin.withdrawn()=>return Err(BtError::Cancelled),
            r=target.open(&task.h,task.id,crate::controller::SourcePhase::Transfer,*self)=>r?,
        };
        if config.expected_peer.is_some_and(|id| id != wire.remote_id) {
            return Err(BtError::Handshake);
        }
        let status = activity.state.clone();
        link.main
            .register_bt(config.peer_id, wire.remote_id, wire.conn, status.clone())?;
        origin.established();
        activity.peer.timing.lock().unwrap().connected();
        let source_id = task.source_id(address, Some(&activity.peer));
        let pex = local.and_then(|addr| {
            super::pex::Channel::resumed(task, &config, &link, address, addr, wire.remote_id)
        });
        let running = session::drive_established(
            task,
            config,
            link,
            session::Clock::Managed(Some(activity)),
            source_id,
            status,
            wire,
            pex,
            None,
            true,
        );
        tokio::select! {biased; _=origin.closed()=>Err(BtError::Cancelled),result=running=>result}
    }
}
impl Protocol for Handoff {
    type Socket = session::Established;
    type Data = ();
    type Error = BtError;
    const CANCELLED: BtError = BtError::Cancelled;
    const TIMEOUT: BtError = BtError::Timeout;
    fn registration(&self) -> Registration {
        Registration::Bt
    }
    fn path(&self) -> Path {
        Path::Tcp
    }
    fn failure(e: BtError) -> Failure {
        Connector::failure(e)
    }
    async fn dial(&self, address: SocketAddr) -> Result<Self::Socket> {
        if self.address != address || Instant::now() >= self.expires {
            return Err(BtError::Cancelled);
        }
        self.wire.lock().unwrap().take().ok_or(BtError::Cancelled)
    }
    async fn exchange(&self, _: &mut Self::Socket, incoming: bool, until: Instant) -> Result<()> {
        if incoming || Instant::now() >= until {
            return Err(BtError::Cancelled);
        }
        Ok(())
    }
}

#[derive(Clone)]
pub(super) struct Connector {
    adaptive: Option<super::adaptive::PeerTiming>,
    punch: Option<std::sync::Arc<super::discovery::Activity>>, // 只有收到有效 Connect 的本次拨号允许匹配交叉 SYN
    utp: Option<UtpEndpoint>,                                  // 重拨继续使用已授权的传输端口
    workers: mse::Workers,                                     // 重拨共用引擎计算上限
    retry: bool,                                               // 仅初次允许协商回退
    config: Config,                                            // 本端与预期对端身份

    address_hash: [u8; 20],
    budget: Bandwidth, // 共享控制预算
}

impl Connector {
    pub(super) fn new(
        h: &crate::EngineHandle,

        identity: super::InfoHash,
        config: Config,
        incoming: bool,
    ) -> Result<Self> {
        if config.idle_timeout.is_zero()
            || Instant::now().checked_add(config.idle_timeout).is_none()
        {
            return Err(crate::Error::InvalidInput.into());
        }

        Ok(Self {
            adaptive: None,
            punch: None,
            utp: None,
            workers: mse::Workers(h.crypto.clone()),
            retry: !incoming && config.encryption.policy == mse::Policy::Allowed,
            address_hash: identity.wire_hash(),
            config,
            budget: h.bandwidth(),
        })
    }

    pub(super) fn timing(mut self, t: Option<super::adaptive::PeerTiming>) -> Self {
        self.adaptive = t;
        self
    }
    pub(super) fn via(mut self, endpoint: Option<&UtpEndpoint>) -> Self {
        self.utp = endpoint.cloned();
        self
    }
}
// 只在建立传输时识别可协调的网络故障。握手和正文期间同名的 I/O 错误不能触发打洞。
fn dial_error(error: io::Error) -> BtError {
    use io::ErrorKind;
    match error.kind() {
        ErrorKind::ConnectionRefused | ErrorKind::ConnectionReset => {
            NetworkError::Failed(Failure::Refused).into()
        }
        ErrorKind::TimedOut => NetworkError::Failed(Failure::Timeout).into(),
        ErrorKind::HostUnreachable | ErrorKind::NetworkUnreachable => {
            NetworkError::Failed(Failure::Unreachable).into()
        }
        ErrorKind::PermissionDenied => NetworkError::Policy.into(),
        ErrorKind::AddrInUse | ErrorKind::WouldBlock | ErrorKind::OutOfMemory => {
            NetworkError::Capacity.into()
        }
        ErrorKind::Interrupted | ErrorKind::NotConnected => NetworkError::Stale.into(),
        _ => error.into(),
    }
}

impl Protocol for Connector {
    type Data = mse::Negotiated;
    type Socket = Stream;
    fn registration(&self) -> Registration {
        Registration::Bt
    }
    fn coordinated(&self) -> bool {
        self.punch.is_some()
    }
    fn attempt_budget(&self) -> Option<std::time::Duration> {
        use super::adaptive::Operation;
        self.adaptive
            .map(|t| t.budget(Operation::Connect) + t.budget(Operation::Handshake))
    }
    fn path(&self) -> Path {
        if self.utp.is_some() {
            Path::Utp
        } else {
            Path::Tcp
        }
    }
    async fn dial(&self, address: SocketAddr) -> Result<Stream> {
        // 驱动启动前已扣除实际拨号名额。现在可解除对本任务其他新请求的让位要求。
        if let Some(activity) = &self.punch {
            activity.dialing();
        }
        let map_error = |e: io::Error| {
            if e.kind() == io::ErrorKind::PermissionDenied {
                super::bt_log!(
                    "peer.policy stage=dial reason=permission path={:?} ipv6={}",
                    self.path(),
                    address.is_ipv6()
                );
            }
            dial_error(e)
        };
        let dial = self
            .adaptive
            .map(|t| t.budget(super::adaptive::Operation::Connect));
        let stream = match &self.utp {
            Some(ep) if self.punch.is_some() => ep.punch(address).map(Stream::Utp),
            Some(ep) => ep.outgoing(address).map(Stream::Utp),
            // 只限制 TCP 建连，给同一会话的 µTP 回退留出时间。握手和正文仍使用原期限。
            None => tokio::time::timeout(
                dial.unwrap_or(std::time::Duration::from_secs(5)),
                TcpStream::connect(address),
            )
            .await
            .unwrap_or_else(|_| Err(io::ErrorKind::TimedOut.into()))
            .map(Stream::Tcp),
        }
        .map_err(map_error)?;
        // µTP 创建字节流时还未收到 SYN 的响应。等它就绪后才进入 BT 握手阶段。
        if let Some(limit) = dial
            && self.utp.is_some()
        {
            tokio::time::timeout(limit, stream.start())
                .await
                .map_err(|_| dial_error(io::ErrorKind::TimedOut.into()))?
                .map_err(map_error)?;
        } else {
            stream.start().await.map_err(map_error)?;
        }
        Ok(stream)
    }
    type Error = BtError;
    const CANCELLED: BtError = BtError::Cancelled;
    const TIMEOUT: BtError = BtError::Timeout;
    fn failure(e: BtError) -> Failure {
        match e {
            BtError::Network(NetworkError::Failed(reason)) => reason,
            BtError::Network(NetworkError::Capacity) => Failure::Throttled,
            BtError::Network(_) | BtError::Cancelled => Failure::Revoked,
            BtError::Handshake => Failure::Content,
            BtError::Encryption => Failure::Credentials,
            BtError::Timeout => Failure::Timeout,
            _ => Failure::Refused,
        }
    }
    fn report(error: BtError) -> BtError {
        match error {
            // 外部调用沿用握手身份不匹配的错误码。保留加密、策略、资源等其他原因。
            BtError::Handshake => NetworkError::Failed(Failure::Content).into(),
            _ => error,
        }
    }
    fn fallback(&self, error: &BtError) -> Option<Self> {
        if !self.retry || *error != BtError::HandshakeInterrupted {
            return None;
        }
        let mut next = self.clone();
        next.retry = false;
        next.config.encryption.prefer_mse = !self.config.encryption.prefer_mse;
        Some(next)
    }

    async fn exchange(
        &self,
        stream: &mut Stream,
        incoming: bool,
        until: Instant,
    ) -> Result<Self::Data> {
        if incoming {
            stream.start().await?;
        }
        // 交叉 SYN 可能让本端变成应答方，只改变握手方向，不扩大原候选授权。
        let incoming =
            incoming || self.punch.is_some() && stream.utp().is_some_and(|s| s.accepted_syn());
        // 首次握手预留重试时间。策略拒绝、身份错误、无效协商字段都不能触发回落。
        let now = Instant::now();
        let end = if self.retry && self.adaptive.is_none() {
            now + self
                .config
                .idle_timeout
                .min(until.saturating_duration_since(now) / 2)
        } else {
            until.min(now + self.config.idle_timeout)
        };
        let end = self.adaptive.map_or(end, |t| {
            end.min(now + t.budget(super::adaptive::Operation::Handshake))
        });
        let mut channel = mse::Channel::new(stream, &self.budget, &self.workers);
        let result = timeout_at(end, self.hello(&mut channel, incoming))
            .await
            .unwrap_or(Err(BtError::Timeout));
        // 控制预算或本地计算慢不能触发重拨。收到有效 MSE 确认后也不再试明文。
        if self.retry
            && Instant::now() < until
            && channel.waiting
            && matches!(
                result,
                Err(BtError::Timeout
                    | BtError::Io(
                        io::ErrorKind::UnexpectedEof
                            | io::ErrorKind::ConnectionReset
                            | io::ErrorKind::BrokenPipe
                    ))
            )
        {
            return Err(BtError::HandshakeInterrupted);
        }
        let (extended, fast, peer_id) = result?;
        let mut data = channel.finish();
        data.peer_id = peer_id;
        data.incoming = incoming;
        data.extended = extended;
        data.fast = fast;
        Ok(data)
    }
}

impl Connector {
    async fn hello(
        &self,
        channel: &mut mse::Channel<'_>,
        incoming: bool,
    ) -> Result<(bool, bool, [u8; 20])> {
        let mut local = [0u8; 68];
        local[..20].copy_from_slice(b"\x13BitTorrent protocol");
        local[48..].copy_from_slice(&self.config.peer_id);
        if !incoming {
            local[25] |= super::extension::BIT;
            local[27] |= super::fast::BIT;
            local[28..48].copy_from_slice(&self.address_hash);
        }
        let remote = channel
            .exchange(
                &local,
                incoming,
                [Some(self.address_hash), None],
                self.config.encryption,
            )
            .await?;
        self.finish_hello(channel, local, remote, incoming).await
    }

    async fn finish_hello(
        &self,
        channel: &mut mse::Channel<'_>,
        mut local: [u8; 68],
        remote: [u8; 68],
        incoming: bool,
    ) -> Result<(bool, bool, [u8; 20])> {
        if remote[..20] != local[..20]
            || remote[48..] == self.config.peer_id
            || self
                .config
                .expected_peer
                .is_some_and(|id| id != remote[48..])
        {
            return Err(BtError::Handshake);
        }
        if remote[28..48] != self.address_hash {
            return Err(BtError::Handshake);
        }
        let fast = remote[27] & super::fast::BIT != 0;
        let extended = remote[25] & super::extension::BIT != 0;
        if incoming {
            if fast {
                local[27] |= super::fast::BIT;
            }
            if extended {
                local[25] |= super::extension::BIT;
            }
            local[28..48].copy_from_slice(&self.address_hash);
            channel.reply(&mut local).await?;
        }
        Ok((
            extended,
            fast,
            remote[48..].try_into().map_err(|_| BtError::Handshake)?,
        ))
    }
}

pub(super) enum Route<'a> {
    Dial(SocketAddr, Option<&'a UtpEndpoint>),
    Punch(SocketAddr, &'a UtpEndpoint, &'a super::pex::Invitation),
    Incoming(Stream, Option<&'a UtpEndpoint>),
}
impl Task {
    /// 使用任务确定的网络地址建立连接。
    /// 完成后按分享策略继续服务，正常关闭返回成功。错误保留已提交的片，可重新连接。
    pub async fn connect(
        &self,
        address: SocketAddr,
        config: Config,
        deadline: Instant,
    ) -> Result<()> {
        if self.torrent().is_private() {
            return Err(BtError::Unsupported);
        }
        self.drive(Route::Dial(address, None), config, deadline, None)
            .await
    }

    /// 接管调用方筛选后的入站 TCP 套接字。先取得入站额度，再核对种子和对端。
    /// 连接由本方法独占，返回或丢弃 future 时关闭。失败不会自动重拨。
    pub async fn accept(&self, stream: TcpStream, config: Config, deadline: Instant) -> Result<()> {
        if self.torrent().is_private() {
            return Err(BtError::Unsupported);
        }
        self.drive(
            Route::Incoming(Stream::Tcp(stream), None),
            config,
            deadline,
            None,
        )
        .await
    }

    /// 从本引擎已绑定的 µTP 端口连接公开种子的指定地址。不会自动尝试 TCP。
    pub async fn connect_utp(
        &self,
        endpoint: &UtpEndpoint,
        address: SocketAddr,

        config: Config,
        deadline: Instant,
    ) -> Result<()> {
        if self.torrent().is_private() {
            return Err(BtError::Unsupported);
        }
        self.drive(Route::Dial(address, Some(endpoint)), config, deadline, None)
            .await
    }

    /// 等待一条 µTP 入站连接。入口归本次调用独占一个 SYN，随后按当前任务执行完整握手。
    /// 仅适用于公开种子，暂停、删除、换网或截止时间到达时停止等待。
    pub async fn accept_utp(
        &self,
        endpoint: &UtpEndpoint,
        config: Config,
        deadline: Instant,
    ) -> Result<()> {
        if self.torrent().is_private() {
            return Err(BtError::Unsupported);
        }
        endpoint.check(&self.h.network())?;
        let stream = tokio::select! {
            biased;
            result=self.revoked()=>return result,
            stream=endpoint.incoming(deadline)=>stream?,
        };
        self.drive(
            Route::Incoming(Stream::Utp(stream), Some(endpoint)),
            config,
            deadline,
            None,
        )
        .await
    }

    // 等待 SYN 以及正常关闭时没有可依赖的下载租约，单独监听管理命令。
    pub(super) async fn revoked(&self) -> Result<()> {
        let mut changes = self.h.network().changes();
        loop {
            changes.borrow_and_update();
            let view = self.h.snapshot(self.id).await?;
            if view.paused_or_deleting() {
                return Err(BtError::Cancelled);
            }
            changes.changed().await.map_err(|_| BtError::Cancelled)?;
        }
    }

    pub(super) async fn drive(
        &self,

        route: Route<'_>,
        config: Config,
        deadline: Instant,
        mut origin: Option<super::discovery::Origin<'_>>,
    ) -> Result<()> {
        if deadline <= Instant::now() {
            return Err(BtError::Timeout);
        }
        let punch = if let Route::Punch(_, _, ticket) = &route {
            Some(*ticket)
        } else {
            None
        };
        let (address, stream, utp) = match route {
            Route::Punch(address, ep, _) => (address, None, Some(ep)),
            Route::Dial(address, utp) => (address, None, utp),
            Route::Incoming(stream, utp) => (stream.peer_addr()?, Some(stream), utp),
        };
        if let Some(ep) = utp {
            ep.check(&self.h.network())?;
        }
        let epoch = origin
            .as_ref()
            .map_or_else(|| self.h.network().epoch(), |peer| peer.epoch);
        let mut protocol =
            Connector::new(&self.h, self.torrent().identity(), config, stream.is_some())?.via(utp);
        let activity = origin.as_ref().and_then(|o| o.activity.clone());
        if self.h.network().task_scoped() {
            protocol = protocol.timing(activity.as_ref().map(|a| *a.peer.timing.lock().unwrap()));
        }
        if punch.is_some() {
            protocol.punch = Some(activity.clone().ok_or(BtError::Cancelled)?);
            protocol.retry = false;
        }
        let managed = activity.is_some();
        let transfer = async {
            let direction = if self.finish_if_ready().await? {
                Upload
            } else {
                Download
            };

            let target = Target {
                address,
                stream,
                direction,
                endpoint: Endpoint::Bt {
                    swarm: self.torrent().content_digest,
                    verified: None,
                },
                epoch,
                deadline,
                idle: config.idle_timeout,
            };
            let opening = target.open(
                &self.h,
                self.id,
                if self.torrent().is_private() {
                    crate::controller::SourcePhase::PrivateTracker
                } else {
                    crate::controller::SourcePhase::Transfer
                },
                protocol,
            );
            let (link, stream, negotiated) = if let Some(auth) = origin.as_ref() {
                tokio::select! {
                    biased;
                    _=auth.withdrawn()=>return Err(BtError::Cancelled),
                    _=async{if let Some(ticket)=punch{ ticket.valid.cancelled().await; }},if punch.is_some()=>return Err(BtError::Cancelled),
                    result=opening=>result?,
                }
            } else {
                opening.await?
            };
            if let Some(ticket) = punch {
                super::bt_log!(
                    "punch.connected task={} round={} via={:?} conn={:?}",
                    self.id.1,
                    ticket.round,
                    ticket.via,
                    link.main.connection()
                );
            } else if let Some(auth) = origin.as_ref() {
                super::bt_log!(
                    "peer.direct task={} conn={:?} sources={:?}",
                    self.id.1,
                    link.main.connection(),
                    auth.sources()
                );
            }
            let clock = if let Some(activity) = activity {
                session::Clock::Managed(Some(activity))
            } else {
                session::Clock::Fixed(deadline)
            };
            let running = session::run(
                self,
                config,
                stream,
                link,
                negotiated,
                clock,
                origin.as_ref().is_some_and(|auth| auth.has_pex()),
            );
            if let Some(auth) = origin.as_mut() {
                auth.established();
                tokio::select! {
                    biased;
                    _=auth.closed()=>Err(BtError::Cancelled),
                    result=running=>result,
                }
            } else {
                running.await
            }
        };
        if !managed {
            return super::utp::run_until(utp, deadline, transfer).await;
        }
        if let Some(ep) = utp {
            tokio::select! {biased; _=ep.cancelled()=>Err(BtError::Cancelled), result=transfer=>result}
        } else {
            transfer.await
        }
    }
}

/// 共享端口上的明文及 MSE 使用相同的候选集合。路由标识只选任务，不能代替完整的身份校验。
pub(crate) async fn accept_shared(
    h: &crate::EngineHandle,
    candidates: Vec<crate::TaskId>,
    config: Config,
    mut stream: Stream,
    admission: crate::network::direct::Admission,
) -> Result<()> {
    let mut targets = std::collections::HashMap::new();
    for id in candidates {
        let Some(task) = Task::current(h, id) else {
            continue;
        };
        let torrent = task.torrent();
        {
            let hash = torrent.info_hash();
            // 相同内容的多个实例、file_tree 截断冲突均不能根据插入顺序挑一个。
            targets
                .entry(hash)
                .and_modify(|target| *target = None)
                .or_insert(Some(id));
        }
    }
    targets.retain(|_, target| target.is_some());
    if targets.is_empty() {
        return Err(BtError::Handshake);
    }
    let path = match &stream {
        Stream::Tcp(_) => Path::Tcp,
        Stream::Utp(_) => Path::Utp,
    };
    let until = admission
        .permit
        .deadline()
        .min(Instant::now() + config.idle_timeout);
    let cancel = admission.permit.cancellation();

    let opening = async {
        stream.start().await?;
        let budget = h.bandwidth();
        let workers = mse::Workers(h.crypto.clone());
        let mut channel = mse::Channel::new(&mut stream, &budget, &workers);
        let mut local = [0; 68];
        local[..20].copy_from_slice(b"\x13BitTorrent protocol");
        local[48..].copy_from_slice(&config.peer_id);
        let remote = channel
            .exchange(
                &local,
                true,
                targets.keys().copied().map(Some),
                config.encryption,
            )
            .await?;
        let id = targets
            .get(&remote[28..48])
            .copied()
            .flatten()
            .ok_or(BtError::Handshake)?;
        let task = Task::current(h, id).ok_or(BtError::Cancelled)?;
        let connector = Connector::new(h, task.torrent().identity(), config, true)?;
        let direction = if task.finish_if_ready().await? {
            Upload
        } else {
            Download
        };
        let link = admission
            .attach(
                h,
                id,
                direction,
                Endpoint::Bt {
                    swarm: task.torrent().content_digest,
                    verified: None,
                },
                path,
            )
            .await?;
        let (extended, fast, peer_id) = connector
            .finish_hello(&mut channel, local, remote, true)
            .await?;
        let mut data = channel.finish();
        data.peer_id = peer_id;
        data.extended = extended;
        data.fast = fast;
        data.incoming = true;
        Ok::<_, BtError>((task, link, data))
    };
    let (task, link, data) = tokio::select! {
        biased;
        _=cancel.cancelled()=>return Err(BtError::Cancelled),
        result=timeout_at(until,opening)=>result.map_err(|_|BtError::Timeout)??,
    };
    session::run(
        &task,
        config,
        stream,
        link,
        data,
        session::Clock::Managed(None),
        false,
    )
    .await
}
