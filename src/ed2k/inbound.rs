//! 同一客户端只完成一次 Hello。回调按在途邀请交付，其余连接由首个文件请求选定任务。
use super::{
    Config, Ed2kError, PeerState, Result, Task,
    hello::{self, Capabilities, Features},
    obfuscation::Socket,
    server, session, wire,
};
use crate::{
    Direction, EngineHandle, Protocol,
    network::{AttemptId, Endpoint, Incoming, Network, NetworkError, Path, direct::Admission},
};
use std::{
    io,
    net::SocketAddrV4,
    sync::{Arc, Mutex, Weak},
};
use tokio::{
    net::TcpStream,
    sync::oneshot,
    time::{Instant, timeout_at},
};

pub(crate) struct Pending {
    pub(super) socket: Socket,
    pub(super) caps: Option<Capabilities>,
}

impl Pending {
    pub(crate) fn raw(stream: TcpStream) -> Self {
        Self {
            socket: Socket::new(stream),
            caps: None,
        }
    }
}

pub(crate) enum Expected {
    Server(server::Endpoint, Option<[u8; 16]>),
    Kad(SocketAddrV4, [u8; 16]),
}
impl Expected {
    fn matches(&self, addr: SocketAddrV4, c: Capabilities) -> bool {
        match *self {
            Self::Server(server::Endpoint::LowId { server, id, port }, user) => {
                c.client_id == id
                    && c.server == Some(server)
                    && c.tcp_port == port
                    && user.is_none_or(|u| u == c.user)
            }
            Self::Kad(peer, user) => {
                peer.ip() == addr.ip() && c.tcp_port == peer.port() && user == c.user
            }
            _ => false,
        }
    }
}

struct Waiter {
    attempt: AttemptId,
    target: Expected,
    reply: oneshot::Sender<Pending>,
}
#[derive(Clone, Default)]
pub(crate) struct Inbox(Arc<Mutex<Vec<Waiter>>>);

impl Inbox {
    pub(crate) async fn wait(&self, attempt: AttemptId, target: Expected) -> io::Result<Pending> {
        let (reply, rx) = oneshot::channel();
        {
            let mut waiting = self.0.lock().unwrap();
            waiting.retain(|w| !w.reply.is_closed());
            waiting.push(Waiter {
                attempt,
                target,
                reply,
            });
        }
        rx.await
            .map_err(|_| io::ErrorKind::ConnectionAborted.into())
    }
    /// 只匹配接受 TCP 时已在等待的请求。普通名额用尽时，仅允许在途回调完成身份核对。
    pub(crate) fn admit(
        &self,
        net: &Network,
        addr: SocketAddrV4,
    ) -> Option<(Incoming, Invitations)> {
        let peers = {
            let mut waiting = self.0.lock().unwrap();
            waiting.retain(|w| !w.reply.is_closed());
            waiting
                .iter()
                .filter(|w| match w.target {
                    Expected::Kad(peer, _) => peer.ip() == addr.ip(),
                    Expected::Server(..) => true, // Low ID 在收到 Hello 前未知来源 IP。
                })
                .map(|w| w.attempt)
                .collect::<Vec<_>>()
        };
        let (permit, reserved) = match net.inbound_for(addr.into(), None, Some(Protocol::Ed2k)) {
            Ok(permit) => (permit, false),
            Err(NetworkError::Capacity) => {
                let permit = peers.iter().find_map(|&id| {
                    net.inbound_for(addr.into(), Some(id), Some(Protocol::Ed2k))
                        .ok()
                })?;
                (permit, true)
            }
            Err(_) => return None,
        };
        Some((
            permit,
            Invitations {
                inbox: self.clone(),
                peers,
                reserved,
            },
        ))
    }
}

pub(crate) struct Invitations {
    inbox: Inbox,
    peers: Vec<AttemptId>,
    reserved: bool,
}

impl Invitations {
    fn take(
        self,
        addr: SocketAddrV4,
        caps: Capabilities,
    ) -> Result<Option<oneshot::Sender<Pending>>> {
        let mut waiting = self.inbox.0.lock().unwrap();
        let mut matches = waiting.iter().enumerate().filter(|(_, w)| {
            self.peers.contains(&w.attempt) && w.target.matches(addr, caps) && !w.reply.is_closed()
        });
        let Some((index, _)) = matches.next() else {
            if self.reserved {
                return Err(Ed2kError::Handshake);
            }
            return Ok(None);
        };
        if matches.next().is_some() {
            return Err(Ed2kError::Handshake);
        }
        Ok(Some(waiting.swap_remove(index).reply))
    }
}

pub(crate) async fn accept_shared(
    h: &EngineHandle,
    candidates: Vec<Weak<Task>>,
    config: Config,
    tcp: TcpStream,
    admission: Admission,
    invitations: Invitations,
) -> Result<()> {
    if candidates.is_empty() {
        return Err(Ed2kError::Cancelled);
    }
    let std::net::SocketAddr::V4(addr) = admission.address else {
        return Err(Ed2kError::Handshake);
    };
    let deadline = admission.deadline;
    let epoch = admission.epoch;
    let cancel = admission.permit.cancellation();
    let until = admission
        .permit
        .deadline()
        .min(Instant::now() + config.idle_timeout);
    let opening = async {
        let budget = h.bandwidth();
        let mut socket = Socket::new(tcp);
        socket.accept(&budget, config).await?;
        // 识别文件之前不通告与单个文件绑定的身份或来源交换能力。
        let features = Features::default();
        let mut caps = hello::receive(&mut socket, &budget, config, true, features).await?;
        if let Some(tx) = invitations.take(addr, caps)? {
            // 此后由原回调路径按 attempt 重新取得许可、复核授权并发送 Answer。
            drop(admission);
            tx.send(Pending {
                socket,
                caps: Some(caps),
            })
            .map_err(|_| Ed2kError::Cancelled)?;
            return Ok(None);
        }
        wire::send(
            &mut socket,
            &budget,
            wire::ANSWER,
            &hello::hello(config, true, None, features, None),
        )
        .await?;
        let mut first = wire::read(&mut socket, &budget)
            .await?
            .ok_or(Ed2kError::Wire)?;
        if matches!(first.op, wire::INFO | wire::INFO_ANSWER) {
            let answer = hello::info(&first, &mut caps, config, false)?;
            if first.op == wire::INFO {
                wire::send(&mut socket, &budget, wire::INFO_ANSWER, &answer).await?;
            }
            first = wire::read(&mut socket, &budget)
                .await?
                .ok_or(Ed2kError::Wire)?;
        }
        if !matches!(
            first.op,
            wire::NAME_REQ | wire::STATE_REQ | wire::HASH_REQ | wire::START
        ) {
            return Err(Ed2kError::Wire);
        }
        let hash = first.data.get(..16).ok_or(Ed2kError::Wire)?;
        let mut matches = candidates
            .iter()
            .filter_map(Weak::upgrade)
            .filter(|t| t.file.hash == hash);
        let task = matches.next().ok_or(Ed2kError::Cancelled)?;
        if matches.next().is_some() || task.file.size > super::LEGACY_MAX && !caps.large {
            return Err(Ed2kError::Capability);
        }
        let link = admission
            .attach(
                h,
                task.id(),
                Direction::Upload,
                Endpoint::Ed2k {
                    verified: None,
                    server: None,
                },
                Path::Tcp,
            )
            .await?;
        let peer = task.peer(link.source, PeerState::Serving, addr.into(), epoch, None)?;
        h.network()
            .ed2k_inbound(epoch, *addr.ip(), config.port.get(), config.user_hash);
        Ok::<_, Ed2kError>(Some((task, socket, caps, link, peer, first)))
    };
    let ready = tokio::select! {
        biased;
        _=cancel.cancelled()=>return Err(Ed2kError::Cancelled),
        result=timeout_at(until,opening)=>result.map_err(|_|Ed2kError::Timeout)??,
    };
    let Some((task, socket, caps, link, peer, first)) = ready else {
        return Ok(());
    };
    session::run(
        &task,
        config,
        (socket, Some(first)),
        caps,
        link,
        peer,
        deadline.into(),
    )
    .await
}
