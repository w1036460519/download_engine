//! 直连对端的独占拨号及入站许可。握手由各协议完成，不在网络层推断对端身份。
pub(crate) mod cipher;
mod crypto;
pub(crate) use crypto::CryptoWorkers;
pub(crate) mod dh;
mod stream;
pub(crate) use stream::{ReadHalf, Stream, WriteHalf};
mod writer;
pub(crate) use writer::{Encoder, Writer};

use super::{
    ChannelLease, ConnectionId, Dial, DriverFuture, Endpoint, Failure, Handshake, Network,
    NetworkError, Path, Route, Source, SourceSpec, Transport,
};
use crate::{Direction, EngineHandle, TaskId};
use std::{
    net::SocketAddr,
    num::NonZeroUsize,
    sync::{Arc, Mutex},
    time::Duration,
};
use tokio::time::{Instant, timeout_at};

pub(crate) trait Protocol: Send + Sync + 'static {
    type Data: Send;
    type Socket: Send;
    fn path(&self) -> Path;
    /// 一次性的会合授权不复用普通直连的失败记录，仍走统一的拨号与容量检查。
    fn coordinated(&self) -> bool {
        false
    }
    fn dial(
        &self,
        address: SocketAddr,
    ) -> impl Future<Output = Result<Self::Socket, Failure>> + Send;
    type Error: From<NetworkError>;
    const CANCELLED: Self::Error;
    const TIMEOUT: Self::Error;
    fn failure(e: Self::Error) -> Failure;
    // 仅在首次出站握手失败后允许协议选择另一种握手。重拨仍须经过相同的通道准入。
    fn fallback(&self, _error: &Self::Error) -> Option<Self>
    where
        Self: Sized,
    {
        None
    }
    fn exchange(
        &self,
        stream: &mut Self::Socket,
        incoming: bool,
        until: Instant,
    ) -> impl Future<Output = Result<Self::Data, Self::Error>> + Send;
}

struct Socket<S, T> {
    id: ConnectionId,
    stream: S,
    data: T,
}
struct Connector<P: Protocol> {
    address: SocketAddr,
    protocol: P,
    socket: Mutex<Option<Socket<P::Socket, P::Data>>>,
    fallback: Mutex<Option<P>>, // 仅携带下一次的协议参数，不保留旧套接字或加密状态
}

fn handshake(endpoint: Endpoint) -> Handshake {
    Handshake {
        endpoint,
        node: None,
        streams: NonZeroUsize::MIN,
    }
}

impl<P: Protocol> Transport for Connector<P> {
    fn exclusive(&self) -> bool {
        true
    }
    fn connect(&self, plan: Dial) -> DriverFuture<'_, Handshake> {
        Box::pin(async move {
            if plan.proxy.is_some()
                || plan.route.path != self.protocol.path()
                || plan.route.address != self.address
            {
                return Err(Failure::Refused);
            }
            let mut stream = self.protocol.dial(self.address).await?;
            let data = self
                .protocol
                .exchange(&mut stream, false, plan.deadline)
                .await
                .map_err(|e| {
                    *self.fallback.lock().unwrap() = self.protocol.fallback(&e);
                    P::failure(e)
                })?;
            if plan.cancel.is_cancelled() {
                return Err(Failure::Revoked);
            }
            *self.socket.lock().unwrap() = Some(Socket {
                id: plan.connection,
                stream,
                data,
            });
            Ok(handshake(plan.endpoint))
        })
    }
}

pub(crate) struct Link {
    pub source: Source,
    pub main: ChannelLease,
    pub direction: Direction,
    pub up: Option<ChannelLease>,
}

// 临时来源在最后一条通道释放后撤销。未完成握手和不允许重拨的入站连接共用此清理路径。
struct IncomingSource<'a>(&'a Network, Option<Source>);
impl Drop for IncomingSource<'_> {
    fn drop(&mut self) {
        if let Some(source) = self.1 {
            self.0.retire_incoming(source);
        }
    }
}

impl Link {
    pub fn upload(&self) -> Option<&ChannelLease> {
        if self.direction == Direction::Upload {
            Some(&self.main)
        } else {
            self.up.as_ref()
        }
    }
}

pub(crate) struct Target<S> {
    pub address: SocketAddr,
    pub stream: Option<S>,
    pub direction: Direction,
    pub endpoint: Endpoint,
    pub epoch: u64,
    pub deadline: Instant,
    pub idle: Duration,
}

async fn register<'a>(
    h: &EngineHandle,
    network: &'a Network,
    id: TaskId,
    phase: crate::controller::SourcePhase,
    direction: Direction,
    spec: SourceSpec,
) -> Result<(ChannelLease, IncomingSource<'a>), NetworkError> {
    let temporary = spec.scope & (1 | COORDINATED) != 0;
    let source = h.register_at(id, phase, spec).await?;
    let provisional = IncomingSource(network, temporary.then_some(source));
    Ok((h.channel(source, direction).await?, provisional))
}

/// 共享监听先取得入站许可，协议识别任务后再申请该任务的通道，转交同一个连接编号。
pub(crate) struct Admission {
    pub permit: super::Incoming,
    pub epoch: u64,
    pub address: SocketAddr,
    pub deadline: Instant,
}

const COORDINATED: u64 = 1 << 2;

fn direct_scope(incoming: bool, path: Path) -> u64 {
    u64::from(incoming) | (u64::from(path == Path::Utp) << 1)
}

impl Admission {
    pub async fn attach(
        self,
        h: &EngineHandle,
        id: TaskId,
        direction: Direction,
        endpoint: Endpoint,
        path: Path,
    ) -> Result<Link, NetworkError> {
        let net = h.network();
        let (main, _provisional) = register(
            h,
            &net,
            id,
            crate::controller::SourcePhase::Transfer,
            direction,
            SourceSpec {
                epoch: self.epoch,
                endpoint: endpoint.clone(),
                scope: direct_scope(true, path),
                routes: vec![Route {
                    path,
                    address: self.address,
                }],
                expires: self.deadline,
                private: false,
                invitation: None,
            },
        )
        .await?;
        let expected = self.permit.id();
        if self.permit.accept_path(&main, handshake(endpoint), path)? != expected {
            return Err(NetworkError::Stale);
        }
        Ok(Link {
            source: main.0.source,
            main,
            direction,
            up: None,
        })
    }
}

impl<S> Target<S> {
    pub async fn open<P: Protocol<Socket = S>>(
        self,
        h: &EngineHandle,
        id: TaskId,
        phase: crate::controller::SourcePhase,
        protocol: P,
    ) -> Result<(Link, S, P::Data), P::Error> {
        let Self {
            address,
            stream,
            direction,
            endpoint,
            epoch,
            deadline,
            idle,
        } = self;
        let net = h.network();
        let path = protocol.path();
        let incoming = stream
            .map(|s| net.inbound(address, None).map(|p| (s, p)))
            .transpose()?;
        let (main, _provisional) = register(
            h,
            &net,
            id,
            phase,
            direction,
            SourceSpec {
                epoch,
                endpoint: endpoint.clone(),
                scope: direct_scope(incoming.is_some(), path)
                    | if protocol.coordinated() {
                        COORDINATED
                    } else {
                        0
                    },
                routes: vec![Route { path, address }],
                expires: deadline,
                private: phase == crate::controller::SourcePhase::PrivateTracker,
                invitation: None,
            },
        )
        .await?;
        let source = main.0.source;
        let (stream, data) = if let Some((mut stream, permit)) = incoming {
            let revoked = permit.cancellation();
            let until = permit.deadline().min(Instant::now() + idle);
            let data = tokio::select! {
                biased;
                _ = revoked.cancelled() => return Err(P::CANCELLED),
                _ = main.cancelled() => return Err(P::CANCELLED),
                result = timeout_at(until, protocol.exchange(&mut stream, true, until)) => result.map_err(|_| P::TIMEOUT)??,
            };
            let id = permit.id();
            if permit.accept_path(&main, handshake(endpoint), path)? != id {
                return Err(P::CANCELLED);
            }
            (stream, data)
        } else {
            let make = |protocol| {
                Arc::new(Connector {
                    address,
                    protocol,
                    socket: Mutex::new(None),
                    fallback: Mutex::new(None),
                })
            };
            let mut connector = make(protocol);
            let id = match main.connect(connector.clone(), None).await {
                Err(e @ NetworkError::Failed(Failure::Refused)) => {
                    let next = connector.fallback.lock().unwrap().take().ok_or(e)?;
                    connector = make(next);
                    main.connect(connector.clone(), None).await?
                }
                result => result?,
            };
            let result = connector
                .socket
                .lock()
                .unwrap()
                .take()
                .ok_or(P::CANCELLED)?;
            if result.id != id {
                return Err(P::CANCELLED);
            }
            (result.stream, result.data)
        };
        Ok((
            Link {
                main,
                direction,
                source,
                up: None,
            },
            stream,
            data,
        ))
    }
}
