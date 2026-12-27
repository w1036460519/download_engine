//! 已授权的 TCP 与 µTP 监听器。接受连接后先获得共享网络许可，查询驱动时只借用匹配配置的任务。
use super::{BtConfig, Ed2kConfig, Request, Runtime, edonkey};
use crate::{
    EngineHandle, Error, Protocol, bt, ed2k,
    network::direct::{Admission, Stream},
};
use std::{net::SocketAddr, sync::Arc, time::Duration};
use tokio::{
    net::TcpListener,
    sync::{mpsc, oneshot},
    task::JoinSet,
    time::{Instant, sleep, timeout_at},
};
use tokio_util::sync::CancellationToken;

/// 每个入站端口独立确认关闭，重新上线只尝试原地址。
pub(super) struct TcpControl {
    protocol: Protocol,
    bound: Arc<std::sync::atomic::AtomicBool>,
    changes: mpsc::Sender<(bool, oneshot::Sender<()>)>,
}

impl TcpControl {
    pub(super) async fn set_online(&self, online: bool) -> Result<(), Error> {
        let (tx, rx) = oneshot::channel();
        self.changes
            .send((online, tx))
            .await
            .map_err(|_| Error::Closed)?;
        rx.await.map_err(|_| Error::Closed)
    }
}

enum Port {
    Bt(Arc<BtConfig>, bt::PeerPolicy),
    Ed2k(Arc<Ed2kConfig>, ed2k::inbound::Inbox),
}

fn validate_timeout(session: Duration, idle: Duration) -> Result<(), Error> {
    let now = Instant::now();
    if [session, idle]
        .iter()
        .any(|d| d.is_zero() || now.checked_add(*d).is_none())
    {
        return Err(Error::InvalidInput);
    }
    Ok(())
}

impl Runtime {
    /// 仅分派同一配置下已经绑定文件的公开任务。由调用方显式选择监听地址。
    pub fn listen_bt(
        &mut self,
        listener: TcpListener,
        config: Arc<BtConfig>,
        allow: bt::PeerPolicy,
    ) -> Result<(), Error> {
        validate_timeout(config.session_timeout, config.connection.idle_timeout)?;
        let addr = listener.local_addr().map_err(|_| Error::InvalidInput)?;
        self.listen(addr, Some(listener), Port::Bt(config, allow));
        Ok(())
    }

    /// 注册尚未开放的端口，首次上线时才绑定。
    pub fn defer_bt(
        &mut self,
        addr: SocketAddr,
        config: Arc<BtConfig>,
        allow: bt::PeerPolicy,
    ) -> Result<(), Error> {
        validate_timeout(config.session_timeout, config.connection.idle_timeout)?;
        self.listen(addr, None, Port::Bt(config, allow));
        Ok(())
    }

    /// 从配置的共享 UDP 端口接收公开任务。只有显式注册后才消费入站 SYN。
    pub async fn listen_bt_utp(&mut self, config: Arc<BtConfig>) -> Result<(), Error> {
        if self.utp_listener.is_some() {
            return Err(Error::Conflict);
        }
        validate_timeout(config.session_timeout, config.connection.idle_timeout)?;
        let port = config.utp.clone().ok_or(Error::InvalidInput)?;
        port.bind_listeners(&self.handle).await;
        for v6 in port.families() {
            self.listeners.spawn(serve_utp(
                self.handle.clone(),
                self.requests.downgrade(),
                self.stop_listeners.clone(),
                config.clone(),
                v6,
            ));
        }
        self.utp_listener = Some(port);
        Ok(())
    }

    /// 当前接受入站 µTP 的地址。离线、绑定失败、仅出站及未注册时均为空。
    pub async fn bt_utp_addr(&self) -> Option<SocketAddr> {
        self.utp_listener.as_ref()?.bound().await
    }

    /// 添加 ED2K 任务之前登记。低 ID 与 Kad 的回调和普通上传复用通告的 TCP 端口。
    pub async fn listen_ed2k(
        &mut self,
        listener: TcpListener,
        config: Arc<Ed2kConfig>,
    ) -> Result<(), Error> {
        let addr = listener.local_addr().map_err(|_| Error::InvalidInput)?;
        self.register_ed2k(addr, Some(listener), config).await
    }

    /// 只登记回调路由，首次上线时才绑定 TCP。
    pub async fn defer_ed2k(
        &mut self,
        addr: SocketAddr,
        config: Arc<Ed2kConfig>,
    ) -> Result<(), Error> {
        self.register_ed2k(addr, None, config).await
    }

    async fn register_ed2k(
        &mut self,
        addr: SocketAddr,
        listener: Option<TcpListener>,
        config: Arc<Ed2kConfig>,
    ) -> Result<(), Error> {
        validate_timeout(config.session_timeout, config.connection.idle_timeout)?;
        if config.incoming.is_some() || addr.port() != config.connection.port.get() {
            return Err(Error::InvalidInput);
        }
        let inbox = ed2k::inbound::Inbox::default();
        let (tx, rx) = oneshot::channel();
        self.requests
            .send(Request::Ed2k(edonkey::Request::Listen(
                Arc::downgrade(&config),
                inbox.clone(),
                tx,
            )))
            .await
            .map_err(|_| Error::Closed)?;
        rx.await.map_err(|_| Error::Closed)??;
        self.listen(addr, listener, Port::Ed2k(config, inbox));
        Ok(())
    }

    /// 未注册返回 None，已注册但离线或绑定失败返回 Some(false)。
    pub fn tcp_listening(&self, protocol: Protocol) -> Option<bool> {
        self.tcp
            .iter()
            .find(|c| c.protocol == protocol)
            .map(|c| c.bound.load(std::sync::atomic::Ordering::Acquire))
    }

    fn listen(&mut self, addr: SocketAddr, mut listener: Option<TcpListener>, port: Port) {
        let protocol = match &port {
            Port::Bt(..) => Protocol::Bt,
            Port::Ed2k(..) => Protocol::Ed2k,
        };
        let (changes, mut rx) = mpsc::channel(1);
        let bound = Arc::new(std::sync::atomic::AtomicBool::new(listener.is_some()));
        self.tcp.push(TcpControl {
            protocol,
            bound: bound.clone(),
            changes,
        });
        let h = self.handle.clone();
        let requests = self.requests.downgrade();
        let stop = self.stop_listeners.clone();
        self.listeners.spawn(async move {
            let mut peers = JoinSet::new();
            loop {
                let accepted = tokio::select! {
                    biased;
                    _=stop.cancelled()=>break,
                    change=rx.recv()=>{
                        let Some((online,ack))=change else {break};
                        if !online {
                            listener=None;
                            peers.shutdown().await;
                        } else if listener.is_none() {
                            listener=TcpListener::bind(addr).await.ok();
                        }
                        bound.store(listener.is_some(),std::sync::atomic::Ordering::Release);
                        let _=ack.send(());
                        continue;
                    },
                    Some(_)=peers.join_next()=>continue,
                    stream=async { listener.as_ref().unwrap().accept().await },if listener.is_some()=>stream,
                };
                let Ok((stream, addr)) = accepted else {
                    // 临时文件描述符不足时避免空转。
                    sleep(Duration::from_millis(100)).await;
                    continue;
                };
                let Some(requests) = requests.upgrade() else {
                    break;
                };
                match &port {
                    Port::Bt(config, allow) if allow(addr) => {
                        dispatch_bt(
                            &h,
                            &requests,
                            &mut peers,
                            config,
                            Stream::bt_tcp(stream, &h.bandwidth()),
                            None,
                        );
                    }
                    Port::Ed2k(config, inbox) => {
                        let SocketAddr::V4(remote) = addr else {
                            continue;
                        };
                        if !(config.allow)(remote) {
                            continue;
                        }
                        let net = h.network();
                        let Ok((epoch, _)) = net.peer_candidates(Protocol::Ed2k) else {
                            continue;
                        };
                        let Some((permit, invites)) = inbox.admit(&net, remote) else {
                            continue;
                        };
                        let until = permit.deadline();
                        let admission = Admission {
                            permit,
                            epoch,
                            address: addr,
                            deadline: Instant::now() + config.session_timeout,
                        };
                        let (tx, rx) = oneshot::channel();
                        if requests
                            .try_send(Request::EdInbound(config.clone(), tx))
                            .is_err()
                        {
                            continue;
                        }
                        let handle = h.clone();
                        let connection = config.connection;
                        peers.spawn(async move {
                            if let Ok(Ok(tasks)) = timeout_at(until, rx).await {
                                let _ = ed2k::inbound::accept_shared(
                                    &handle, tasks, connection, stream, admission, invites,
                                )
                                .await;
                            }
                        });
                    }
                    _ => continue,
                }
            }

            peers.shutdown().await;
        });
    }
}

// 只有获取了同一引擎的入站名额，才可以应答 µTP SYN 或读取 BT 握手。
fn dispatch_bt(
    h: &EngineHandle,
    requests: &mpsc::Sender<Request>,
    peers: &mut JoinSet<()>,
    config: &Arc<BtConfig>,
    stream: Stream,
    endpoint: Option<&bt::UtpEndpoint>,
) {
    let net = h.network();
    let Ok((epoch, _)) = net.peer_candidates(Protocol::Bt) else {
        return;
    };
    if endpoint.is_some_and(|ep| ep.check(&net).is_err()) {
        return;
    }
    let Ok(address) = stream.peer_addr() else {
        return;
    };
    let Ok(permit) = net.inbound_for(address, None, Some(Protocol::Bt)) else {
        return;
    };
    let (tx, rx) = oneshot::channel();
    if requests
        .try_send(Request::BtInbound(config.clone(), tx))
        .is_err()
    {
        return;
    }
    let until = permit.deadline();
    let cancelled = permit.cancellation();
    let admission = Admission {
        permit,
        epoch,
        address,
        deadline: Instant::now() + config.session_timeout,
    };
    let connection = config.connection;
    let handle = h.clone();
    peers.spawn(async move {
        let tasks = tokio::select! {
            biased;
            _=cancelled.cancelled()=>return,
            tasks=timeout_at(until, rx)=>tasks,
        };
        if let Ok(Ok(tasks)) = tasks {
            let _ = bt::accept_shared(&handle, tasks, connection, stream, admission).await;
        }
    });
}

async fn serve_utp(
    h: EngineHandle,
    requests: mpsc::WeakSender<Request>,
    stop: CancellationToken,
    config: Arc<BtConfig>,
    v6: bool,
) {
    let Some(port) = &config.utp else {
        return;
    };
    let net = h.network();
    let mut changes = super::jobs::Changes::new(&h);
    let mut peers = JoinSet::new();
    let listen = async {
        loop {
            if net.peer_candidates(Protocol::Bt).is_err() {
                if changes.changed().await.is_err() {
                    break;
                }
                continue;
            }
            let Ok(ep) = port.endpoint_for(&h, v6).await else {
                sleep(Duration::from_secs(2)).await;
                continue;
            };
            // 临时出站端口不得接收入站任务。网络换代后重试原通告端口。
            if !port.accepts(&ep) {
                ep.cancelled().await;
                continue;
            }
            loop {
                tokio::select! {
                    biased;
                    _=ep.cancelled()=>break,
                    Some(_)=peers.join_next()=>continue,
                    result=ep.accept()=>{
                        let Ok(stream) = result else { break; };
                        let Some(requests) = requests.upgrade() else { return; };
                        dispatch_bt(&h, &requests, &mut peers, &config, Stream::Utp(stream), Some(&ep));
                    }
                }
            }
            // 旧网络尚在等待任务列表或带宽的会话也须释放对路由器的引用。
            peers.shutdown().await;
        }
    };
    tokio::select! {
        biased;
        _=stop.cancelled()=>{},
        _=listen=>{},
    }
    peers.shutdown().await;
}
