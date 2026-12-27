//! BEP 29。每个引擎每种地址族共用一个 UDP 端口，按来源和接收编号分派。连接名额由公共网络层管理。
mod congestion;
mod driver;
mod flow;
mod punch;
mod send;
mod stream;
#[cfg(test)]
mod tests;
mod wire;
use super::{Network, NetworkError};
use crate::{Bandwidth, Direction};
use driver::Driver;
use punch::{Open, Punch, Routes};
use std::{
    collections::VecDeque,
    io,
    net::SocketAddr,
    sync::{
        Arc, Mutex, Weak,
        atomic::{AtomicU64, Ordering},
    },
};
pub(crate) use stream::Stream;
use tokio::{
    net::UdpSocket,
    sync::mpsc,
    time::{Duration, Instant, timeout_at},
};
use tokio_util::sync::CancellationToken;
use wire::{Kind, Packet};

pub(crate) type AddressPolicy = Arc<dyn Fn(SocketAddr) -> bool + Send + Sync>;
type Key = (SocketAddr, u16);
struct Arrival {
    packet: Packet,     // 已完成格式和长度检查
    at: Instant,        // 收包时间，不包括等待应用消费的时间
    remote: SocketAddr, // UDP 的实际来源
    generation: u64,    // 暂停之前收到的 SYN 不得在恢复后接入
}

struct Finished {
    slot: usize,
    owner: CancellationToken,
    net: Network,
    done: CancellationToken,
}
impl Drop for Finished {
    fn drop(&mut self) {
        // Router 的 Drop 先于 socket 字段释放，只有这里才能向外宣告端口已可复用。
        let mut state = self.net.inner.lock().unwrap();
        let slot = &mut state.utp[self.slot];
        if slot.as_ref() == Some(&self.owner) {
            *slot = None;
        }
        drop(state);
        self.net.changed.notify_one();
        self.done.cancel();
    }
}
/// 只允许完成 BT 握手并被托管的确切路由跨过暂停。新 SYN 和其他路径仍检查当前代号。
#[derive(Clone)]
struct Route {
    tx: mpsc::Sender<Arrival>,
    generation: u64,
    retained: bool,
}

struct Router {
    socket: UdpSocket,                      // 所有会话共享的端口
    net: Network,                           // 网络换代及暂停许可
    epoch: u64,                             // 当前网络版本
    stop: CancellationToken,                // 撤销接收器和连接
    budget: Bandwidth,                      // UDP 包头使用共享控制额度
    allow: AddressPolicy,                   // 每次收发前复核对端
    origin: Instant,                        // 微秒时间戳的单调起点
    closed: Mutex<VecDeque<send::Receipt>>, // 最终确认丢失时仍能应答 FIN
    routes: Mutex<Routes>,                  // 每条已注册路径独立有界
    resends: Arc<AtomicU64>,                // 本次绑定成功发出的重传包数
    _finished: Finished,                    // 最后释放，通知等待方现在可以重新绑定
}
impl Drop for Router {
    fn drop(&mut self) {
        self.stop.cancel();
    }
}

struct Handle {
    done: CancellationToken,                              // 端口实际释放信号
    router: Weak<Router>, // 离线后即使应用保留旧句柄也可释放 UDP 端口
    local: SocketAddr,    // 实际绑定地址
    pending: tokio::sync::Mutex<mpsc::Receiver<Arrival>>, // 未应答的新 SYN
    stop: CancellationToken, // 最后一个句柄退出时停止分派
    resends: Arc<AtomicU64>, // 统计随端口重建而重置
}
impl Drop for Handle {
    fn drop(&mut self) {
        self.stop.cancel();
    }
}

/// BT 的共享 µTP 端口。克隆共用同一端口，不自动向外部节点拨号。
#[derive(Clone)]
pub struct Endpoint(Arc<Handle>);
impl Endpoint {
    pub(crate) fn check_bind(net: &Network, local: SocketAddr) -> Result<u64, NetworkError> {
        let s = net.inner.lock().unwrap();
        s.limits()?;
        if !s.policy.p2p || s.policy.proxy.is_some() || s.bt_paused || local.ip().is_multicast() {
            return Err(NetworkError::Policy);
        }
        if s.utp[usize::from(local.is_ipv6())].is_some() {
            return Err(NetworkError::Capacity);
        }
        Ok(s.epoch)
    }

    // 系统绑定期间网络可能已换代。只有再次通过策略检查才能持有端口。
    pub(crate) fn attach(
        net: Network,
        budget: Bandwidth,
        epoch: u64,
        socket: UdpSocket,
        local: SocketAddr,
        allow: AddressPolicy,
    ) -> Result<Self, NetworkError> {
        let stop = CancellationToken::new();
        {
            let mut s = net.inner.lock().unwrap();
            s.limits()?;
            if s.epoch != epoch || !s.policy.p2p || s.policy.proxy.is_some() || s.bt_paused {
                return Err(NetworkError::Stale);
            }
            if s.utp[usize::from(local.is_ipv6())].is_some() {
                return Err(NetworkError::Capacity);
            }
            s.utp[usize::from(local.is_ipv6())] = Some(stop.clone());
        }
        let resends = Arc::new(AtomicU64::new(0));
        let done = CancellationToken::new();
        let router = Arc::new(Router {
            _finished: Finished {
                slot: usize::from(local.is_ipv6()),
                owner: stop.clone(),
                net: net.clone(),
                done: done.clone(),
            },
            socket,
            net,
            epoch,
            stop: stop.clone(),
            budget,
            allow,
            origin: Instant::now(),
            closed: Default::default(),
            routes: Default::default(),
            resends: resends.clone(),
        });
        let (tx, rx) = mpsc::channel(32);
        let handle = Handle {
            done,
            router: Arc::downgrade(&router),
            local,
            pending: tokio::sync::Mutex::new(rx),
            stop,
            resends,
        };
        tokio::spawn(async move {
            tokio::select! {biased; _=router.stop.cancelled()=>{}, _=router.listen(tx)=>{}}
            router.stop.cancel();
        });
        Ok(Self(Arc::new(handle)))
    }
    /// 返回实际绑定地址。仅当入口可达时才向其他节点声明此端口。
    pub fn local_addr(&self) -> SocketAddr {
        self.0.local
    }
    /// 返回本次绑定累计的数据及 FIN 重传次数，不计入 BT 有效上传量。
    pub fn retransmissions(&self) -> u64 {
        self.0.resends.load(Ordering::Relaxed)
    }
    /// 停止新连接并撤销所有克隆的在途操作。等待最后一个会话及接收器释放端口。
    pub async fn shutdown(&self) {
        self.0.stop.cancel();
        self.0.done.cancelled().await;
    }

    pub(crate) async fn cancelled(&self) {
        self.0.stop.cancelled().await;
    }
    pub(crate) fn is_closed(&self) -> bool {
        self.0.stop.is_cancelled()
    }
    fn router(&self) -> Result<Arc<Router>, NetworkError> {
        if self.0.stop.is_cancelled() {
            return Err(NetworkError::Stale);
        }
        self.0.router.upgrade().ok_or(NetworkError::Stale)
    }
    pub(crate) fn check(&self, net: &Network) -> Result<(), NetworkError> {
        let r = self.router()?;
        if !net.same(&r.net) || r.epoch != net.epoch() {
            return Err(NetworkError::Stale);
        }
        Ok(())
    }
    pub(crate) fn outgoing(&self, address: SocketAddr) -> io::Result<Stream> {
        let router = self.router().map_err(|_| io::ErrorKind::NotConnected)?;
        router.open(address, Open::Dial)
    }
    pub(crate) async fn incoming(&self, deadline: Instant) -> io::Result<Stream> {
        timeout_at(deadline, self.accept())
            .await
            .map_err(|_| io::ErrorKind::TimedOut)?
    }

    pub(crate) async fn accept(&self) -> io::Result<Stream> {
        let wait = async {
            let mut rx = self.0.pending.lock().await;
            while let Some(syn) = rx.recv().await {
                let router = self.router().map_err(|_| io::ErrorKind::Interrupted)?;
                if syn.at.elapsed() >= Duration::from_secs(3)
                    || router.generation() != Some(syn.generation)
                {
                    continue;
                }
                match router.open(syn.remote, Open::Incoming(syn)) {
                    Ok(stream) => return Ok(stream),
                    Err(e)
                        if matches!(
                            e.kind(),
                            io::ErrorKind::AddrInUse | io::ErrorKind::PermissionDenied
                        ) =>
                    {
                        continue;
                    }
                    Err(e) => return Err(e),
                }
            }
            Err(io::ErrorKind::Interrupted.into())
        };
        tokio::select! {
            biased;
            _=self.0.stop.cancelled()=>Err(io::ErrorKind::Interrupted.into()),
            result=wait=>result,
        }
    }
}
impl Router {
    fn generation(&self) -> Option<u64> {
        let state = self.net.inner.lock().unwrap();
        (!state.bt_paused && !self.stop.is_cancelled()).then_some(state.bt_generation)
    }
    fn allowed(&self, address: SocketAddr) -> bool {
        super::address_ok(address)
            && Some(address) != self.socket.local_addr().ok()
            && (self.allow)(address)
    }
    fn stamp(&self, now: Instant) -> u32 {
        now.saturating_duration_since(self.origin).as_micros() as u32
    }
    fn open(self: &Arc<Self>, address: SocketAddr, mode: Open) -> io::Result<Stream> {
        if self.socket.local_addr()?.is_ipv6() != address.is_ipv6() {
            return Err(io::ErrorKind::AddrNotAvailable.into());
        }
        if !self.allowed(address) {
            return Err(io::ErrorKind::PermissionDenied.into());
        }
        let generation = self.generation().ok_or(io::ErrorKind::Interrupted)?;
        let punch = matches!(mode, Open::Punch);
        let syn = match mode {
            Open::Incoming(syn) => Some(syn),
            _ => None,
        };
        if syn.as_ref().is_some_and(|s| s.generation != generation) {
            return Err(io::ErrorKind::Interrupted.into());
        }
        let mut routes = self.routes.lock().unwrap();
        // 对端地址只能对应一次打洞。普通端口队列里尚未接管的旧 SYN 不能抢走本次连接。
        if (punch || syn.is_some()) && routes.crossing.contains_key(&address) {
            return Err(io::ErrorKind::AddrInUse.into());
        }
        let mut id = syn
            .as_ref()
            .map(|a| a.packet.id.wrapping_add(1))
            .unwrap_or(0);
        for _ in 0..8 {
            if syn.is_none() {
                id = getrandom::u32().map_err(|_| io::ErrorKind::Other)? as u16;
            }
            if !routes.live.contains_key(&(address, id))
                && self.recent((address, id), generation).is_none()
            {
                break;
            }
        }
        let key = (address, id);
        if routes.live.contains_key(&key) || self.recent(key, generation).is_some() {
            return Err(io::ErrorKind::AddrInUse.into());
        }
        let punch = if punch {
            Some(Punch::reserve(self, &mut routes, key)?)
        } else {
            None
        };
        let (tx, rx) = mpsc::channel(64);
        routes.live.insert(
            key,
            Route {
                tx,
                generation,
                retained: false,
            },
        );
        let driver = Driver::new(self.clone(), key, generation, rx, syn, punch);
        Ok(Stream::new(driver))
    }
    async fn listen(&self, pending: mpsc::Sender<Arrival>) {
        let mut buf = [0u8; wire::MAX_PACKET + 1];
        loop {
            let (n, remote) = match self.socket.recv_from(&mut buf).await {
                Ok(v) => v,
                Err(e)
                    if matches!(
                        e.kind(),
                        io::ErrorKind::ConnectionRefused
                            | io::ErrorKind::ConnectionReset
                            | io::ErrorKind::Interrupted
                    ) =>
                {
                    continue;
                }
                Err(_) => return,
            };
            self.budget.sockets.peer_utp.received(n);
            let at = Instant::now();
            if !self.allowed(remote) {
                continue;
            }
            let Some(packet) = Packet::parse(&buf[..n]) else {
                continue;
            };
            let id = if packet.kind == Kind::Syn {
                packet.id.wrapping_add(1)
            } else {
                packet.id
            };
            let dest = self
                .routes
                .lock()
                .unwrap()
                .destination((remote, id), packet.kind);
            let retained = dest.as_ref().filter(|route| route.retained);
            // 此编号已完成两层握手，迟到或冲突的 SYN 不能让旧会话误用新的代号。
            if retained.is_some() && packet.kind == Kind::Syn {
                continue;
            }
            let Some(generation) = retained
                .map(|route| route.generation)
                .or_else(|| self.generation())
            else {
                continue;
            };
            if dest.as_ref().is_some_and(|r| r.generation != generation) {
                continue;
            }
            let tx = dest
                .as_ref()
                .map(|route| &route.tx)
                .or_else(|| (packet.kind == Kind::Syn).then_some(&pending));
            let receipt = if tx.is_none() && packet.kind == Kind::Fin {
                self.recent((remote, id), generation)
                    .filter(|r| r.ack == packet.seq)
            } else {
                None
            };
            if receipt.is_none() && tx.is_none_or(|tx| tx.capacity() == 0) {
                continue;
            }
            if self
                .budget
                .control_message(
                    Direction::Download,
                    n - packet.body.len(),
                    &self.stop,
                    || Ok(()),
                )
                .await
                .is_err()
            {
                continue;
            }
            if self.stop.is_cancelled()
                || retained.is_none() && self.generation() != Some(generation)
            {
                continue;
            }
            if let Some(r) = receipt {
                self.repeat_ack(r, self.stamp(at).wrapping_sub(packet.stamp))
                    .await;
            } else if let Some(tx) = tx {
                let _ = tx.try_send(Arrival {
                    packet,
                    at,
                    remote,
                    generation,
                });
            }
        }
    }
}
