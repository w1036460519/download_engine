//! 显式探测本机入站路径。TCP 回连与第三方 UDP 入站需要不同的证据，任何结果只属于当前网络。
mod state;
use super::{
    Addr, Contact, Core, Ed2kError, Error, Node, Result, VERSION,
    rpc::Calls,
    valid,
    wire::{Answer, Request},
};
use crate::{
    ed2k::{Config, hello, wire},
    network::{KadRound, NetworkError},
};
use state::Kind;
pub(super) use state::Probes;
use std::{
    net::{Ipv4Addr, SocketAddr},
    num::NonZeroU16,
    sync::Arc,
    time::Duration,
};
use tokio::{
    net::TcpStream,
    sync::oneshot,
    time::{Instant, timeout_at},
};

const LIFE: Duration = Duration::from_secs(30 * 60);
const CHECK_UDP: wire::Op = (0xc5, 0xa7);
const TCP_ACK: wire::Op = (0xc5, 0xa8);

/// 单次成功的入站观测。只对该测试路径和端口有效，内网或回环不能表示公网。
#[derive(Debug, Clone, Copy, Eq, PartialEq)]
pub struct Observation {
    pub witness: Ipv4Addr,             // 协助本机测试的节点
    pub port: u16,                     // TCP 实际监听端口或收到 UDP 测试的端口
    pub observed_ip: Option<Ipv4Addr>, // 仅 TCP 检查对方报告，不能据此重写本机配置
    pub until: Instant,                // 本网络内证据有效期
}

/// 任意一次超时或带偏差的测试均不足以判定防火墙状态。
#[derive(Debug, Default, Clone, Copy, Eq, PartialEq)]
pub enum Status {
    #[default]
    Unknown, // 尚未验证或证据过期
    Checking,               // 已准入，正在建立证据
    Reachable(Observation), // 已完成相应方向的实际入站
    Inconclusive,           // 上一次探测未得到足够证据
}

/// 两个方向相互独立，换网后旧节点整体失效。
#[derive(Debug, Clone, Copy, Eq, PartialEq)]
pub struct Reachability {
    pub tcp: Status, // 请求远端经 TCP 回连
    pub udp: Status, // 经独立 TCP 会话请求远端发送 UDP
}

impl Node {
    /// 获取当前节点的主动探测状态。关闭、离线或换网后旧句柄返回 Cancelled。
    pub fn reachability(&self) -> Result<Reachability> {
        Ok(self.core()?.probes.snapshot())
    }

    /// 请已完成混淆往返的 Kad 7 及以上路由节点 via 测试本机 TCP 监听端口。
    /// config 必须与本机登记的用户和端口一致，expected_user 未知时传 None。
    /// 调用方在 deadline 前将入站流交给 [Self::accept_tcp_check]。成功返回单次观测。
    /// 缺少端点证据返回 Capability，重复探测受并发及重试间隔限制，撤销和超时作废本轮票据。
    pub async fn check_tcp(
        &self,
        via: Contact,
        config: Config,
        deadline: Instant,
    ) -> Result<Observation> {
        let core = self.core()?;
        if via.version < 7
            || !core.allowed(via.address)
            || core.crypto.cached(via).is_none()
            || !core.table.lock().unwrap().verified(via)
        {
            return Err(Ed2kError::Capability);
        }
        core.check(Kind::Tcp(via), config, deadline).await
    }

    /// 将本轮正在等待的 TCP 回连交给探测任务。成功时接管流，其他入站原样退回供通常接入处理。
    /// 只在本机监听端口和预期来源 IP 都匹配时接管，握手、端口声明和 ACK 仍需验证。
    pub fn accept_tcp_check(&self, stream: TcpStream) -> std::result::Result<(), TcpStream> {
        let Ok(core) = self.core() else {
            return Err(stream);
        };
        core.probes
            .accept(stream, core.local.tcp_port, &core.network)
    }

    /// 通过调用方批准的独立 ED2K TCP 端点 witness 测试 UDP 入站，external 为 None 时只测内部端口。
    /// config 与 [Self::check_tcp] 共用本机身份约束。对方需声明 Kad 6 及以上和允许的 UDP 端点。
    /// 成功返回通过本轮校验的端口观测，近期有 UDP 往来或对方报告测试偏差时返回 Capability。
    /// deadline 含连接、握手与等待，超时和取消均不再接受迟到结果。
    pub async fn check_udp(
        &self,
        witness: Addr,
        config: Config,
        external: Option<NonZeroU16>,
        deadline: Instant,
    ) -> Result<Observation> {
        if !valid(witness) || external.is_some_and(|v| v.get() == 53) {
            return Err(Error::InvalidInput.into());
        }
        let core = self.core()?;
        if !(core.settings.allow)(witness) {
            return Err(NetworkError::Policy.into());
        }
        if witness.ip() == core.local.address.ip() && witness.port() == core.local.tcp_port {
            return Err(Error::InvalidInput.into());
        }
        core.check(
            Kind::Udp(witness, external.map_or(0, NonZeroU16::get)),
            config,
            deadline,
        )
        .await
    }
}

impl Core {
    async fn check(
        self: Arc<Self>,
        kind: Kind,
        config: Config,
        deadline: Instant,
    ) -> Result<Observation> {
        if deadline <= Instant::now() {
            return Err(Ed2kError::Timeout);
        }
        if config.user_hash == [0; 16]
            || config.port.get() != self.local.tcp_port
            || config.idle_timeout.is_zero()
            || config.expected_user == Some(config.user_hash)
            || config.expected_user == Some([0; 16])
        {
            return Err(Error::InvalidInput.into());
        }
        let round = self.lease.round()?;
        let deadline = deadline.min(Instant::now() + round.timeout.min(config.idle_timeout));
        let stop = round.cancel.child_token();
        let _guard = stop.clone().drop_guard();
        // 由独立任务持有 TCP 流和网络许可，调用者停止轮询也不会妨碍全局暂停收尾。
        tokio::spawn(async move {
            if stop.is_cancelled() {
                return Err(Ed2kError::Cancelled);
            }
            let ticket = super::envelope::ticket()?;
            let (mut active, rx) = self.probes.start(kind, ticket)?;
            self.files.lock().unwrap().bind_user(config.user_hash)?;
            let exchange = async {
                match kind {
                    Kind::Tcp(peer) => self.tcp(&round, peer, config, ticket, rx).await,
                    Kind::Udp(addr, external) => {
                        self.udp(&round, addr, config, external, ticket, rx).await
                    }
                }
            };
            let result = tokio::select! {
                biased;
                _=stop.cancelled()=>Err(Ed2kError::Cancelled),
                result=timeout_at(deadline,exchange)=>result.map_err(|_|Ed2kError::Timeout)?,
            };
            if stop.is_cancelled() {
                return Err(Ed2kError::Cancelled);
            }
            let proof = result?;
            if let Kind::Tcp(peer) = kind {
                if !self.allowed(peer.address) {
                    return Err(NetworkError::Policy.into());
                }
                self.network
                    .ed2k_inbound(round.epoch, proof.witness, proof.port, config.user_hash);
            }
            active.complete(proof);
            drop(active);
            self.network.wake_discovery();
            Ok(proof)
        })
        .await
        .map_err(|_| Ed2kError::Cancelled)?
    }

    async fn tcp(
        &self,
        round: &KadRound,
        peer: Contact,
        config: Config,
        ticket: u32,
        rx: oneshot::Receiver<state::Event>,
    ) -> Result<Observation> {
        let calls = Calls::new(self, round);
        let reported = calls.request(
            peer.address,
            Request::Firewall {
                tcp: self.local.tcp_port,
                user: config.user_hash,
                options: config.crypt.flags(),
                ticket,
            },
            Some(peer),
        );
        let incoming = async {
            let state::Event::Tcp(socket, admission, mut ack) =
                rx.await.map_err(|_| Ed2kError::Cancelled)?
            else {
                return Err(Ed2kError::Wire);
            };
            let cancel = admission.cancellation();
            if !self.allowed(peer.address) {
                return Err(NetworkError::Policy.into());
            }
            let handshake = async {
                let mut socket = crate::ed2k::obfuscation::Socket::new(socket);
                socket.accept(&self.budget, config).await?;
                let hello = hello::exchange(
                    &mut socket,
                    &self.budget,
                    config,
                    true,
                    Some((self.local.address.port(), VERSION)),
                    hello::Features::default(),
                )
                .await?;
                if hello.tcp_port != peer.tcp_port
                    || hello.kad_version < 7
                    || hello.kad_port != peer.address.port()
                {
                    return Err(Ed2kError::Handshake);
                }
                // aMule 按本机 Hello 中的 Kad 版本选择确认通道。UDP 确认可晚于 TCP 正常关闭。
                tokio::select! {
                    result = &mut ack => result.map_err(|_| Ed2kError::Cancelled),
                    frame = wire::read(&mut socket, &self.budget) => match frame? {
                        Some(f) if f.op == TCP_ACK && f.body == 0 && f.data.is_empty() => Ok(()),
                        Some(_) => Err(Ed2kError::Handshake),
                        None => ack.await.map_err(|_| Ed2kError::Cancelled),
                    },
                }
            };
            tokio::select! {
                biased;
                _=cancel.cancelled()=>Err(Ed2kError::Cancelled),
                result=handshake=>result,
            }
        };
        let (answer, ()) = tokio::try_join!(reported, incoming)?;
        let Answer::Observed(ip) = answer else {
            return Err(Ed2kError::Wire);
        };
        Ok(Observation {
            witness: *peer.address.ip(),
            port: self.local.tcp_port,
            observed_ip: Some(ip),
            until: Instant::now() + LIFE,
        })
    }

    async fn udp(
        &self,
        round: &KadRound,
        addr: Addr,
        config: Config,
        external: u16,
        ticket: u32,
        rx: oneshot::Receiver<state::Event>,
    ) -> Result<Observation> {
        let port = self.local.address.port();
        let remote;
        {
            let _permit = round.probe_dial(addr.into())?;
            if !(self.settings.allow)(addr) {
                return Err(NetworkError::Policy.into());
            }
            let key = config.crypt.outbound(config.expected_user, None)?;
            let mut socket = crate::ed2k::obfuscation::Socket::new(TcpStream::connect(addr).await?);
            socket.initiate(&self.budget, key).await?;
            let caps = hello::exchange(
                &mut socket,
                &self.budget,
                config,
                false,
                Some((port, VERSION)),
                hello::Features::default(),
            )
            .await?;
            remote = Addr::new(*addr.ip(), caps.kad_port);
            if caps.kad_version < 6 || caps.tcp_port != addr.port() || !self.allowed(remote) {
                return Err(Ed2kError::Capability);
            }
            let mut request = Vec::with_capacity(8);
            request.extend(port.to_le_bytes());
            request.extend(external.to_le_bytes());
            request.extend(ticket.to_le_bytes());
            let mut message = wire::packet(CHECK_UDP, &request, 0);
            self.budget
                .control_message(
                    crate::Direction::Upload,
                    message.len(),
                    &round.cancel,
                    || Ok(()),
                )
                .await?;
            socket.encode(&mut message);
            let socket = socket.tcp();
            let mut bytes = message.as_slice();
            while !bytes.is_empty() {
                socket.writable().await?;
                if !(self.settings.allow)(addr) || !self.allowed(remote) {
                    return Err(NetworkError::Policy.into());
                }
                match self
                    .probes
                    .write_udp_request(socket, remote, port, ticket, bytes)
                {
                    Ok(n) => bytes = &bytes[n..],
                    Err(Ed2kError::Io(std::io::ErrorKind::WouldBlock)) => continue,
                    Err(e) => return Err(e),
                }
            }
        }
        let state::Event::Udp(found) = rx.await.map_err(|_| Ed2kError::Cancelled)? else {
            return Err(Ed2kError::Capability);
        };
        if !(self.settings.allow)(addr)
            || !self.allowed(remote)
            || !self.probes.independent(*addr.ip())
        {
            return Err(Ed2kError::Capability);
        }
        Ok(Observation {
            witness: *addr.ip(),
            port: found,
            observed_ip: None,
            until: Instant::now() + LIFE,
        })
    }
}
