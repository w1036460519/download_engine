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
    fn attempt_budget(&self) -> Option<Duration> {
        None
    }
    /// Hybrid 任务的两种出站寻址版本分别计入候选额度。
    fn registration(&self) -> super::Registration {
        super::Registration::Standard
    }
    /// 一次性的会合授权不复用普通直连的失败记录，仍走统一的拨号与容量检查。
    fn coordinated(&self) -> bool {
        false
    }
    fn dial(
        &self,
        address: SocketAddr,
    ) -> impl Future<Output = Result<Self::Socket, Self::Error>> + Send;
    type Error: From<NetworkError> + Copy + Send;
    const CANCELLED: Self::Error;
    const TIMEOUT: Self::Error;
    // 连接池只接收通用分类。独占拨号的调用方可同时取回具体错误。
    fn failure(e: Self::Error) -> Failure;
    fn report(error: Self::Error) -> Self::Error {
        NetworkError::Failed(Self::failure(error)).into()
    }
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
// 外层准入超时可能先于协议 Future 返回。已经建立传输时不得再当成地址不可达。
#[derive(Clone, Copy)]
enum Phase<E> {
    Pending,
    Dialing,
    Handshake,
    Failed(E),
}

struct Connector<P: Protocol> {
    address: SocketAddr,
    protocol: P,
    socket: Mutex<Option<Socket<P::Socket, P::Data>>>,
    phase: Mutex<Phase<P::Error>>,
}

fn handshake(endpoint: Endpoint) -> Handshake {
    Handshake {
        endpoint,
        node: None,
        streams: NonZeroUsize::MIN,
    }
}

impl<P: Protocol> Connector<P> {
    fn failed(&self, error: P::Error) -> Failure {
        *self.phase.lock().unwrap() = Phase::Failed(error);
        P::failure(error)
    }

    async fn open(
        self: &Arc<Self>,
        main: &ChannelLease,
        deadline: Instant,
    ) -> Result<ConnectionId, P::Error> {
        // 等待会合应答时不占拨号名额。应答到达恰遇本机额度用尽时，最多等一个
        // 拨号滑窗加调度余量。仅重试尚未进入传输驱动的准入，不重复使用已发的 SYN。
        let until = deadline.min(Instant::now() + Duration::from_millis(1100));
        let mut delay = Duration::from_millis(25);
        let result = loop {
            let attempt = main
                .connect_with_budget(self.clone(), None, self.protocol.attempt_budget())
                .await;
            if !matches!(attempt, Err(NetworkError::Capacity))
                || !self.protocol.coordinated()
                || !matches!(*self.phase.lock().unwrap(), Phase::Pending)
            {
                break attempt;
            }
            let retry = main
                .slot
                .net
                .task_dial_retry(main.slot.source.task)
                .unwrap_or_else(|| Instant::now() + delay);
            if retry >= until {
                break attempt;
            }
            tokio::select! {
                biased;
                _ = main.cancelled() => return Err(P::CANCELLED),
                _ = tokio::time::sleep_until(retry) => {}
            }
            if Instant::now() >= until {
                break attempt;
            }
            delay = (delay * 2).min(Duration::from_millis(200));
        };
        result.map_err(|error| {
            match (error, *self.phase.lock().unwrap()) {
                (NetworkError::Failed(_), Phase::Failed(detail)) => P::report(detail),
                // 还未进入拨号的等待不能累计对端失败，也不能触发协调。
                (NetworkError::Failed(Failure::Timeout), Phase::Pending) => {
                    NetworkError::Capacity.into()
                }
                (NetworkError::Failed(Failure::Timeout), Phase::Handshake) => P::TIMEOUT,
                // 准入层撤销、过期或容量不足时保留它自己的判定。
                _ => error.into(),
            }
        })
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
                return Err(self.failed(NetworkError::Policy.into()));
            }
            *self.phase.lock().unwrap() = Phase::Dialing;
            let mut stream = self
                .protocol
                .dial(self.address)
                .await
                .map_err(|e| self.failed(e))?;
            *self.phase.lock().unwrap() = Phase::Handshake;
            let data = self
                .protocol
                .exchange(&mut stream, false, plan.deadline)
                .await
                .map_err(|e| self.failed(e))?;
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
    kind: super::Registration,
) -> Result<(ChannelLease, IncomingSource<'a>), NetworkError> {
    let temporary = spec.scope & (1 | COORDINATED) != 0;
    let source = h.register_at(id, phase, spec, kind).await?;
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
            super::Registration::Standard,
        )
        .await?;
        let expected = self.permit.id();
        if self.permit.accept_path(&main, handshake(endpoint), path)? != expected {
            return Err(NetworkError::Stale);
        }
        Ok(Link {
            source: main.slot.source,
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
            if incoming.is_some() {
                super::Registration::Standard
            } else {
                protocol.registration()
            },
        )
        .await?;
        let source = main.slot.source;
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
                    phase: Mutex::new(Phase::Pending),
                })
            };
            let mut connector = make(protocol);
            let id = match connector.open(&main, deadline).await {
                Err(e) => {
                    let next = connector.protocol.fallback(&e).ok_or(e)?;
                    connector = make(next);
                    connector.open(&main, deadline).await?
                }
                Ok(id) => id,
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
