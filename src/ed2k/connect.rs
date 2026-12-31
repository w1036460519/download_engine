//! 只连接上层已经授权的地址。直连与经显式审批的 Server 回连共用握手准入及文件会话。
use super::{
    Config, Ed2kError, Hash, PeerState, Result, Task,
    hello::{self, Capabilities},
    kad,
    obfuscation::Socket,
    server, session,
};
use crate::{
    Bandwidth,
    Direction::{Download, Upload},
    Error, Share,
    network::{
        Endpoint, Failure, NetworkError,
        direct::{Link, Protocol, Target},
    },
};
use std::net::SocketAddr;
use tokio::{
    net::TcpStream,
    time::{Instant, timeout_at},
};

use super::sources::Route;

pub(super) enum Reply {
    Server(server::Reply),
    Kad(kad::Reply),
}
impl Reply {
    fn valid(&self, addr: SocketAddr) -> bool {
        match self {
            Self::Server(s) => s.valid(addr),
            Self::Kad(k) => k.valid(addr),
        }
    }
}

enum Authorization {
    Direct(Option<Route>),
    Callback(Reply),
}

impl Authorization {
    fn valid(&self, address: SocketAddr) -> bool {
        match self {
            Self::Direct(route) => route.as_ref().is_none_or(|a| a.valid(address)),
            Self::Callback(r) => r.valid(address),
        }
    }

    fn handshake(&self, config: Config) -> Result<Option<Hash>> {
        let opts = match self {
            Self::Direct(Some(a)) => a.options(),
            Self::Direct(None) => None,
            Self::Callback(Reply::Server(s)) => s.options,
            Self::Callback(Reply::Kad(k)) => k.options,
        };
        config.crypt.outbound(config.expected_user, opts)
    }
}

struct Connector {
    target_user: Option<Hash>, // 协商时的目标用户，拨号前及协商后复核来源
    config: Config,
    budget: Bandwidth,
    features: hello::Features,
    approval: Authorization,
    attempt: Option<std::time::Duration>,
}
impl Protocol for Connector {
    type Socket = Socket;
    fn attempt_budget(&self) -> Option<std::time::Duration> {
        self.attempt
    }
    async fn dial(&self, address: SocketAddr) -> Result<Socket> {
        if !self.approval.valid(address) {
            return Err(NetworkError::Failed(Failure::Revoked).into());
        }
        TcpStream::connect(address)
            .await
            .map(Socket::new)
            .map_err(|_| NetworkError::Failed(Failure::Unreachable).into())
    }
    type Error = Ed2kError;
    type Data = Capabilities;
    const TIMEOUT: Ed2kError = Ed2kError::Timeout;
    const CANCELLED: Ed2kError = Ed2kError::Cancelled;
    fn failure(e: Ed2kError) -> Failure {
        match e {
            Ed2kError::Network(NetworkError::Failed(reason)) => reason,
            Ed2kError::Cancelled => Failure::Revoked,
            Ed2kError::Handshake => Failure::Credentials,
            _ => Failure::Refused,
        }
    }
    async fn exchange(
        &self,
        stream: &mut Socket,
        incoming: bool,
        _until: Instant,
    ) -> Result<Capabilities> {
        let addr = stream.tcp().peer_addr()?;
        if !self.approval.valid(addr) {
            return Err(Ed2kError::Cancelled);
        }
        if incoming {
            stream.accept(&self.budget, self.config).await?;
        } else {
            stream.initiate(&self.budget, self.target_user).await?;
        }
        if !self.approval.valid(addr) {
            return Err(Ed2kError::Cancelled);
        }
        let caps = match &self.approval {
            Authorization::Direct(_) => {
                hello::exchange(
                    stream,
                    &self.budget,
                    self.config,
                    incoming,
                    None,
                    self.features,
                )
                .await?
            }
            Authorization::Callback(reply) => match reply {
                Reply::Server(s) => {
                    hello::initiate_callback(
                        stream,
                        &self.budget,
                        self.config,
                        s.session(),
                        self.features,
                    )
                    .await?
                }
                Reply::Kad(k) => {
                    let caps = hello::exchange(
                        stream,
                        &self.budget,
                        self.config,
                        false,
                        Some(k.kad()),
                        self.features,
                    )
                    .await?;
                    if caps.tcp_port != addr.port() {
                        return Err(Ed2kError::Handshake);
                    }
                    caps
                }
            },
        };
        if !self.approval.valid(addr) {
            return Err(Ed2kError::Cancelled);
        }
        Ok(caps)
    }
}

impl Task {
    /// 主动连接指定端点。完成任务上主动提供分享，未完成任务向对端请求文件。
    /// 会话以本轮下载完成、远端关闭、取消或截止时间为界。断线重试由上层安排。
    pub async fn connect(
        &self,
        address: SocketAddr,
        config: Config,
        deadline: Instant,
    ) -> Result<()> {
        self.drive(address, None, config, deadline.into(), None)
            .await
    }

    /// 接管已筛选的 TCP 入站连接，只服务当前任务已验证且获准的片。
    /// 返回或丢弃 future 时释放连接。未获授权的任务在握手前拒绝。
    pub async fn accept(&self, stream: TcpStream, config: Config, deadline: Instant) -> Result<()> {
        self.drive(
            stream.peer_addr()?,
            Some(stream),
            config,
            deadline.into(),
            None,
        )
        .await
    }

    pub(super) async fn drive(
        &self,
        address: SocketAddr,
        stream: Option<TcpStream>,
        config: Config,
        budget: super::timing::Budget<'_>,
        approval: Option<Route>,
    ) -> Result<()> {
        let deadline = budget.deadline;
        if config.user_hash == [0; 16]
            || config.idle_timeout.is_zero()
            || Instant::now().checked_add(config.idle_timeout).is_none()
        {
            return Err(Error::InvalidInput.into());
        }
        if Instant::now() >= deadline {
            return Err(Ed2kError::Timeout);
        }
        let transfer = async {
            let epoch = self.h.network().epoch();
            let inbound = stream.is_some();
            let direction = if stream.is_some() || self.finish_if_ready().await? {
                if approval.is_some() {
                    return Err(Ed2kError::Cancelled);
                }
                Upload
            } else {
                Download
            };
            if direction == Download {
                self.queue().check(address, epoch)?;
            }
            let sx = self.exchange().open(config, address);
            let approval = Authorization::Direct(approval);
            let key = if inbound {
                None
            } else {
                approval.handshake(config)?
            };
            let target = Target {
                address,
                stream: stream.map(Socket::new),
                direction,
                endpoint: Endpoint::Ed2k {
                    verified: None,
                    server: None,
                },
                epoch,
                deadline,
                idle: config.idle_timeout,
            };
            let connector = Connector {
                config,
                features: hello::Features::files(self, config, sx.is_some()),
                budget: self.h.bandwidth(),
                approval,
                target_user: key,
                attempt: budget.timing.as_ref().map(|t| t.connect_budget()),
            };
            let (link, stream, caps) = target
                .open(
                    &self.h,
                    self.id,
                    crate::controller::SourcePhase::Transfer,
                    connector,
                )
                .await?;
            if inbound
                && let SocketAddr::V4(remote) = address
                && stream.tcp().local_addr()?.port() == config.port.get()
            {
                self.h.network().ed2k_inbound(
                    epoch,
                    *remote.ip(),
                    config.port.get(),
                    config.user_hash,
                );
            }
            Ok::<_, Ed2kError>(((link, stream, caps), epoch, sx))
        };
        let (connection, epoch, sx) = timeout_at(deadline, transfer)
            .await
            .map_err(|_| Ed2kError::Timeout)??;
        self.run_peer(config, budget, connection, epoch, sx).await
    }

    pub(super) async fn open_reply(
        &self,
        config: Config,
        address: SocketAddr,
        reply: Reply,
        epoch: u64,
        deadline: Instant,
    ) -> Result<(Link, Socket, Capabilities)> {
        if config.idle_timeout.is_zero()
            || Instant::now().checked_add(config.idle_timeout).is_none()
        {
            return Err(Error::InvalidInput.into());
        }
        if Instant::now() >= deadline {
            return Err(Ed2kError::Timeout);
        }
        let target = Target {
            address,
            stream: None,
            direction: Upload,
            endpoint: Endpoint::Ed2k {
                verified: None,
                server: match &reply {
                    Reply::Server(s) => Some(s.session().server.into()),
                    Reply::Kad(_) => None,
                },
            },
            epoch,
            deadline,
            idle: config.idle_timeout,
        };
        let approval = Authorization::Callback(reply);
        let connector = Connector {
            target_user: approval.handshake(config)?,
            attempt: None,
            config,
            features: hello::Features::files(self, config, false),
            budget: self.h.bandwidth(),
            approval,
        };
        target
            .open(
                &self.h,
                self.id,
                crate::controller::SourcePhase::Transfer,
                connector,
            )
            .await
    }

    pub(super) async fn run_peer(
        &self,
        config: Config,
        mut budget: super::timing::Budget<'_>,
        (link, stream, caps): (Link, Socket, Capabilities),
        epoch: u64,
        mut sx: Option<super::sx::Session>,
    ) -> Result<()> {
        if self.file.size > super::LEGACY_MAX && !caps.large {
            return Err(Ed2kError::Capability);
        }
        if let Some(exchange) = &mut sx {
            exchange.connected(stream.tcp().local_addr()?);
        }
        let peer = self.peer(
            link.source,
            if link.direction == Upload {
                PeerState::Serving
            } else {
                PeerState::Negotiating
            },
            stream.tcp().peer_addr()?,
            epoch,
            sx,
        )?;
        if let Some(t) = budget.timing.as_mut() {
            t.connected();
        }
        let fixed = budget.session.is_none();
        let deadline = budget.deadline;
        let run = session::run(self, config, (stream, None), caps, link, peer, budget);
        let result = if fixed {
            timeout_at(deadline, run)
                .await
                .map_err(|_| Ed2kError::Timeout)?
        } else {
            run.await
        };
        if result == Err(Ed2kError::Cancelled)
            && self
                .h
                .snapshot(self.id)
                .await
                .is_ok_and(|v| v.task.share == Share::TargetReached)
        {
            return Ok(());
        }
        result
    }
}
