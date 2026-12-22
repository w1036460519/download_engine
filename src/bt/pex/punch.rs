//! BEP 55 只在一个公开任务的活动邻居中协调，B 不转发正文。
//! 请求和应答绑定物理连接，扩展撤回、离线或暂停均撤销未完成的会合。
mod relay;
#[cfg(test)]
mod tests;
mod wire;
use super::{Core, book::Book, channel::Channel, reachable};
use crate::bt::quality::{Counters, Dispatch, Request};
use crate::{
    bt::{Result, Swarm, Task, bt_log, session::Gate},
    network::{ConnectionId, direct::Writer},
};
use std::{
    cell::OnceCell,
    collections::HashMap,
    net::SocketAddr,
    sync::{
        Arc,
        atomic::{AtomicBool, AtomicU64, Ordering},
    },
    time::Duration,
};
use tokio::{
    sync::{mpsc, oneshot},
    time::{Instant, sleep_until, timeout_at},
};
use tokio_util::sync::CancellationToken;
use wire::Message;

// 等待 B 回应期间不持有连接、拨号许可或正文窗口。数量另行封顶。
const MAX_PENDING: usize = 4;
const RESPONSE: Duration = Duration::from_secs(5);
const INVITE: Duration = Duration::from_secs(8);
static NEXT: AtomicU64 = AtomicU64::new(1);

type Key = (ConnectionId, SocketAddr);
type Reply = std::result::Result<(), u32>;

#[derive(Default)]
pub(super) struct State {
    lanes: HashMap<ConnectionId, Lane>,
    waiting: HashMap<Key, Waiting>,
    offers: HashMap<(Swarm, SocketAddr), Invitation>,
}

/// 仅包含发给这个已握手邻居的有界控制队列。不能因此延长套接字寿命。
struct Lane {
    code: Option<u8>,
    tx: mpsc::Sender<Frame>,
    valid: CancellationToken,
    // 首次转达 CONNECT 时才分配。端口撤回只撤销依赖该地址的转发，
    // 暂停、改号或断开取消父令牌时，所有会合消息同时失效。
    relay: OnceCell<CancellationToken>,
    gate: Gate,
    next_relay: Option<Instant>,
    next_offer: Option<Instant>,
}

// 引荐撤回时同时撤销排队中的请求，不能等排队结束才校验授权。
struct Waiting {
    reply: oneshot::Sender<Reply>,
    dispatch: Dispatch,
    queued: CancellationToken,
}

struct Frame {
    gate: Gate,
    request: Option<(crate::TaskId, u64, Dispatch)>,
    connect: bool,
    data: Vec<u8>,
    valid: CancellationToken,
    other: CancellationToken,
    deadline: Instant,
}

impl Lane {
    fn relay_token(&self) -> &CancellationToken {
        self.relay.get_or_init(|| self.valid.child_token())
    }

    fn enabled(&self) -> bool {
        self.code.is_some()
            && !self.gate.changed()
            && !self.gate.paused()
            && !self.valid.is_cancelled()
    }

    fn frame(&self, msg: Message, other: &CancellationToken) -> Frame {
        let connect = matches!(msg, Message::Connect(_));
        Frame {
            gate: self.gate.clone(),
            request: None,
            connect,
            data: msg.frame(self.code.expect("negotiated holepunch")),
            valid: if connect {
                self.relay_token()
            } else {
                &self.valid
            }
            .clone(),
            other: other.clone(),
            deadline: Instant::now() + RESPONSE,
        }
    }
}

impl State {
    pub(super) fn endpoint_changed(&mut self, id: ConnectionId) {
        if let Some(token) = self.lanes.get_mut(&id).and_then(|lane| lane.relay.take()) {
            token.cancel();
        }
    }

    pub(super) fn supports(&self, id: &ConnectionId) -> bool {
        self.lanes.get(id).is_some_and(Lane::enabled)
    }

    pub(super) fn withdraw(&mut self, id: ConnectionId, addr: Option<SocketAddr>) {
        self.waiting.retain(|&(via, target), pending| {
            if via == id && addr.is_none_or(|a| a == target) {
                pending.queued.cancel();
                return false;
            }
            true
        });
    }

    pub(super) fn reset(&mut self, id: ConnectionId, gate: Option<Gate>) {
        self.withdraw(id, None);
        self.offers.retain(|_, v| v.via != id);
        if let Some(lane) = self.lanes.get_mut(&id) {
            lane.valid.cancel();
            lane.valid = CancellationToken::new();
            lane.relay.take();
            if let Some(gate) = gate {
                lane.gate = gate;
            }
        }
    }

    pub(super) fn remove(&mut self, id: ConnectionId) {
        self.reset(id, None);
        self.lanes.remove(&id);
    }

    pub(super) fn negotiate(&mut self, id: ConnectionId, code: Option<u8>) -> bool {
        if let Some(lane) = self.lanes.get_mut(&id)
            && lane.code != code
        {
            lane.code = code;
            self.reset(id, None);
            return true;
        }
        false
    }

    pub(super) fn invitations(&mut self) -> Vec<(Swarm, SocketAddr, Invitation)> {
        let now = Instant::now();
        self.offers.retain(|_, v| v.available(now));
        self.offers
            .iter()
            .map(|(&(s, a), v)| (s, a, v.clone()))
            .collect()
    }
}

/// B 发给 C 的邀请不可重放。所有发现快照共享同一个消费标记。
#[derive(Clone)]
pub(crate) struct Invitation {
    pub(in crate::bt) valid: CancellationToken,
    pub(in crate::bt) via: ConnectionId,
    pub(in crate::bt) round: u64,
    pub(in crate::bt) downloading: bool, // A 排队时的需求，C 领取时独立判断
    until: Instant,
    used: Arc<AtomicBool>,
}
impl Invitation {
    pub(in crate::bt) fn available(&self, now: Instant) -> bool {
        now < self.until && !self.valid.is_cancelled() && !self.used.load(Ordering::Relaxed)
    }
    pub(in crate::bt) fn claim(&self) -> bool {
        self.available(Instant::now()) && !self.used.swap(true, Ordering::Relaxed)
    }
}

pub(in crate::bt) struct Inbox {
    rx: mpsc::Receiver<Frame>,
    quality: Counters,
    stop: CancellationToken,
}

impl Channel {
    pub(in crate::bt) fn can_punch(&self) -> bool {
        self.core.punches.is_some() && !self.core.stop.is_cancelled()
    }

    pub(in crate::bt) fn inbox(&self, gate: Gate) -> Option<Inbox> {
        if !self.can_punch() {
            return None;
        }
        let (tx, rx) = mpsc::channel(8);
        self.core.book.lock().unwrap().punch.lanes.insert(
            self.id,
            Lane {
                tx,
                gate,
                valid: CancellationToken::new(),
                relay: OnceCell::new(),
                code: None,
                next_relay: None,
                next_offer: None,
            },
        );
        Some(Inbox {
            rx,
            quality: self.core.quality.clone(),
            stop: self.core.stop.clone(),
        })
    }

    pub(in crate::bt) fn reset_punches(&self, gate: Gate) {
        self.core
            .book
            .lock()
            .unwrap()
            .punch
            .reset(self.id, Some(gate));
    }
}

/// 只在尚未开始写时丢弃过时消息。已开始的控制帧必须写完或关闭整个连接。
pub(in crate::bt) async fn serve(inbox: Option<Inbox>, writer: Writer) -> Result<()> {
    if let Some(mut inbox) = inbox {
        while let Some(frame) = inbox.rx.recv().await {
            let mut gate = frame.gate.clone();
            let result = writer
                .optional_control(
                    &frame.data,
                    &inbox.stop,
                    async {
                        tokio::select! {
                            _=gate.next()=>{},
                            _=frame.valid.cancelled()=>{},
                            _=frame.other.cancelled()=>{},
                            _=sleep_until(frame.deadline)=>{},
                        }
                    },
                    || {
                        !frame.gate.changed()
                            && !frame.gate.paused()
                            && !frame.valid.is_cancelled()
                            && !frame.other.is_cancelled()
                            && Instant::now() < frame.deadline
                    },
                )
                .await;
            match result {
                Err(e) if e.kind() == std::io::ErrorKind::WouldBlock => {}
                Ok(true) => {
                    if frame.connect {
                        inbox.quality.record(|s| s.relay.connect_frames_sent += 1);
                    }
                    if let Some((task, round, dispatch)) = frame.request {
                        dispatch.written();
                        bt_log!("punch.sent task={} round={round}", task.1);
                    }
                }
                Ok(false) => {}
                Err(e) => return Err(e.into()),
            }
        }
    }
    std::future::pending().await
}

struct Pending {
    core: Arc<Core>,
    key: Key,
    valid: CancellationToken,
}
impl Drop for Pending {
    fn drop(&mut self) {
        self.valid.cancel();
        self.core
            .book
            .lock()
            .unwrap()
            .punch
            .waiting
            .remove(&self.key);
    }
}

impl Book {
    fn connected(&self, swarm: Swarm, address: SocketAddr) -> bool {
        self.live.values().any(|peer| {
            peer.swarm == swarm && (peer.remote == address || peer.endpoint() == Some(address))
        })
    }

    fn reporter(
        &self,
        swarm: Swarm,
        address: SocketAddr,
        advertised: bool,
    ) -> Option<ConnectionId> {
        self.leads
            .get(&(swarm, address))?
            .reporters
            .iter()
            .copied()
            .filter(|id| {
                self.punch.lanes.get(id).is_some_and(|lane| {
                    lane.enabled() && !lane.tx.is_closed() && lane.tx.capacity() > 0
                }) && self
                    .live
                    .get(id)
                    .is_some_and(|c| c.swarm == swarm && c.extension.is_some())
            })
            .min_by_key(|id| {
                // 同一目标可能由多方引荐。优先选已观察到我方 UDP 地址的 µTP 邻居，
                // 其次是知道我方监听端口的 TCP 邻居，最后才依赖第三方自行掌握映射。
                let contact = &self.live[id];
                let mapping = if contact.utp {
                    0
                } else if advertised || contact.incoming {
                    1
                } else {
                    2
                };
                let queued = self
                    .punch
                    .waiting
                    .keys()
                    .filter(|(via, _)| via == id)
                    .count();
                (mapping, queued)
            })
    }
}

/// A 只向亲自引荐过这个端点的 B 申请。同一地址的其他发现来源不能代替该授权。
pub(in crate::bt) async fn request(
    task: &Task,
    swarm: Swarm,
    address: SocketAddr,
    deadline: Instant,
    activity: Option<&crate::bt::discovery::Activity>,
) -> Option<Invitation> {
    task.h.bt.quality.record(|s| s.requests.considered += 1);
    let core = task.pex().0.lock().unwrap().upgrade()?;
    let until = deadline.min(Instant::now() + RESPONSE);
    if until <= Instant::now() || core.capacity().ok()? == 0 || !(core.settings.peer)(address) {
        return None;
    }
    let downloading = task.needs_data();
    let (wait, rx, offer, via_utp, mut observation) = {
        let mut book = core.book.lock().unwrap();
        if book.connected(swarm, address) || book.punch.waiting.len() >= MAX_PENDING {
            return None;
        }
        let via = book.reporter(swarm, address, core.settings.port.is_some())?;
        let key = (via, address);
        if book.punch.waiting.contains_key(&key) {
            return None;
        }
        let lane = book.punch.lanes.get(&via)?;
        let slot = lane.tx.try_reserve().ok()?;
        let observation = Request::queued(&core.quality, downloading);
        let valid = CancellationToken::new();
        let round = NEXT.fetch_add(1, Ordering::Relaxed);
        let mut frame = lane.frame(Message::Rendezvous(address), &valid);
        frame.request = Some((task.id(), round, observation.dispatch.clone()));
        frame.deadline = until;
        slot.send(frame);
        let offer = Invitation {
            downloading,
            valid: lane.valid.clone(),
            via,
            round,
            until: deadline,
            used: Arc::default(),
        };
        let (tx, rx) = oneshot::channel();
        book.punch.waiting.insert(
            key,
            Waiting {
                reply: tx,
                dispatch: observation.dispatch.clone(),
                queued: valid.clone(),
            },
        );
        (
            Pending {
                core: core.clone(),
                key,
                valid,
            },
            rx,
            offer,
            book.live[&via].utp,
            observation,
        )
    };
    // 获得真实引荐连接的发送位置后才参与本任务的调度。拒绝或取消时随尝试释放。
    if let Some(activity) = activity {
        activity.expect_dial(task, core.epoch);
    }
    let round = offer.round;
    bt_log!(
        "punch.request task={} round={round} via={:?} via_utp={via_utp} advertised_port={}",
        task.id().1,
        offer.via,
        core.settings.port.is_some()
    );
    let result = tokio::select! {
        _=core.stop.cancelled()=>return None,
        res=timeout_at(until,rx)=>res,
    };
    drop(wait);
    let book = core.book.lock().unwrap();
    let authorized = book.punch.supports(&offer.via)
        && !book.connected(swarm, address)
        && book
            .leads
            .get(&(swarm, address))
            .is_some_and(|lead| lead.reporters.contains(&offer.via));
    match result {
        Ok(Ok(Ok(()))) if authorized && offer.available(Instant::now()) => {
            bt_log!(
                "punch.connect task={} round={round} role=initiator",
                task.id().1
            );
            observation.accepted();
            Some(offer)
        }
        Ok(Ok(Err(code))) => {
            observation.rejected();
            bt_log!(
                "punch.rejected task={} round={round} code={code}",
                task.id().1
            );
            None
        }
        _ => {
            if result.is_err() && authorized {
                observation.timeout();
            }
            bt_log!(
                "punch.ended task={} round={round} timeout={}",
                task.id().1,
                result.is_err()
            );
            None
        }
    }
}
