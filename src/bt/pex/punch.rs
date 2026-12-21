//! BEP 55 只在一个公开任务的活动邻居中协调，B 不转发正文。
//! 请求和应答绑定物理连接，扩展撤回、离线或暂停均撤销未完成的会合。
mod relay;
mod wire;
use super::{Core, book::Book, channel::Channel, reachable};
use crate::{
    bt::{Result, Swarm, Task, bt_log, session::Gate},
    network::{ConnectionId, direct::Writer},
};
use std::{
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
    gate: Gate,
    next_relay: Option<Instant>,
    next_offer: Option<Instant>,
}

// 引荐撤回时同时撤销排队中的请求，不能等排队结束才校验授权。
struct Waiting {
    reply: oneshot::Sender<Reply>,
    queued: CancellationToken,
}

struct Frame {
    gate: Gate,
    request: Option<(crate::TaskId, u64)>,
    data: Vec<u8>,
    valid: CancellationToken,
    other: CancellationToken,
    deadline: Instant,
}

impl Lane {
    fn enabled(&self) -> bool {
        self.code.is_some()
            && !self.gate.changed()
            && !self.gate.paused()
            && !self.valid.is_cancelled()
    }

    fn frame(&self, msg: Message, other: &CancellationToken) -> Frame {
        Frame {
            gate: self.gate.clone(),
            request: None,
            data: msg.frame(self.code.expect("negotiated holepunch")),
            valid: self.valid.clone(),
            other: other.clone(),
            deadline: Instant::now() + RESPONSE,
        }
    }
}

impl State {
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
                code: None,
                next_relay: None,
                next_offer: None,
            },
        );
        Some(Inbox {
            rx,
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
                    if let Some((task, round)) = frame.request {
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

    fn reporter(&self, swarm: Swarm, address: SocketAddr) -> Option<ConnectionId> {
        self.leads
            .get(&(swarm, address))?
            .reporters
            .iter()
            .copied()
            .filter(|id| {
                self.punch.supports(id)
                    && self
                        .live
                        .get(id)
                        .is_some_and(|c| c.swarm == swarm && c.extension.is_some())
            })
            .min_by_key(|id| {
                self.punch
                    .waiting
                    .keys()
                    .filter(|(via, _)| via == id)
                    .count()
            })
    }
}

/// A 只向亲自引荐过这个端点的 B 申请。同一地址的其他发现来源不能代替该授权。
pub(in crate::bt) async fn request(
    task: &Task,
    swarm: Swarm,
    address: SocketAddr,
    deadline: Instant,
) -> Option<Invitation> {
    let core = task.pex().0.lock().unwrap().upgrade()?;
    let until = deadline.min(Instant::now() + RESPONSE);
    if until <= Instant::now() || core.capacity().ok()? == 0 || !(core.settings.peer)(address) {
        return None;
    }
    let (wait, rx, offer) = {
        let mut book = core.book.lock().unwrap();
        if book.connected(swarm, address) || book.punch.waiting.len() >= MAX_PENDING {
            return None;
        }
        let via = book.reporter(swarm, address)?;
        let key = (via, address);
        if book.punch.waiting.contains_key(&key) {
            return None;
        }
        let lane = book.punch.lanes.get(&via)?;
        let valid = CancellationToken::new();
        let round = NEXT.fetch_add(1, Ordering::Relaxed);
        let mut frame = lane.frame(Message::Rendezvous(address), &valid);
        frame.request = Some((task.id(), round));
        frame.deadline = until;
        lane.tx.try_send(frame).ok()?;
        let offer = Invitation {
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
        )
    };
    let round = offer.round;
    bt_log!(
        "punch.request task={} round={round} via={:?}",
        task.id().1,
        offer.via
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
            Some(offer)
        }
        Ok(Ok(Err(code))) => {
            bt_log!(
                "punch.rejected task={} round={round} code={code}",
                task.id().1
            );
            None
        }
        _ => {
            bt_log!(
                "punch.ended task={} round={round} timeout={}",
                task.id().1,
                result.is_err()
            );
            None
        }
    }
}
