//! 每次只授权一次非阻塞 I/O。限速器内部的短期许可不会交给调用方跨 await 保存。
mod activity;
pub(crate) use activity::Activity;
mod bucket;
mod socket;
pub use socket::{BtTraffic, SocketBytes};
pub(crate) use socket::{Counted, Meter};
mod control;
pub use control::{ControlBudget, ControlUsage};
mod queue;

use crate::{Direction, Protocol, TaskId};
use bucket::Bucket;
use queue::State;
use std::{
    io,
    num::NonZeroU64,
    sync::{Arc, Mutex},
    time::Duration,
};
use tokio::{sync::Notify, time::Instant};
use tokio_util::sync::CancellationToken;

/// 连接管理器为同一协议中的同一来源分配稳定标识。复用连接和重连沿用该标识。
#[derive(Clone, Copy, Debug, Eq, Hash, PartialEq, serde::Serialize, serde::Deserialize)]
pub struct PeerId(pub NonZeroU64);

/// 同一次正文传输必须满足所有适用的上限。Peer 上限跨任务、按协议隔离。
#[derive(Clone, Copy, Debug, Eq, Hash, PartialEq, serde::Serialize, serde::Deserialize)]
pub enum Scope {
    Combined,
    Direction(Direction),
    Protocol(Protocol, Direction),
    Task(TaskId, Direction),
    Peer(Protocol, PeerId, Direction),
}

#[derive(Default, Clone, Copy, Debug, Eq, PartialEq, serde::Serialize, serde::Deserialize)]
#[serde(deny_unknown_fields)]
pub enum Limit {
    #[default]
    Unlimited,
    Blocked,
    Rate {
        bytes_per_second: NonZeroU64,
        burst: NonZeroU64,
    },
}

#[derive(Default, Debug, Clone, Copy, Eq, PartialEq, serde::Serialize)]
pub struct Usage {
    pub transferred: u128,
    pub held: u128,
    pub refunded: u128,
}

#[derive(Clone, Copy, Eq, PartialEq)]
pub(crate) struct Flow(pub TaskId, pub Protocol, pub Direction);

/// 分享策略可能再次缩小令牌许可。上传统计与限速器按同一授权上限记账。
pub(crate) struct TransferReport {
    pub permitted: usize,
    pub reported: usize,
}

impl TransferReport {
    pub fn charged(&self) -> usize {
        self.reported.min(self.permitted)
    }
}

impl Flow {
    fn peer(self, id: PeerId) -> Scope {
        Scope::Peer(self.1, id, self.2)
    }

    pub(crate) fn scopes(self) -> [Scope; 4] {
        [
            Scope::Combined,
            Scope::Direction(self.2),
            Scope::Protocol(self.1, self.2),
            Scope::Task(self.0, self.2),
        ]
    }
}

/// 只有 Engine 创建分配器，各方向和协议共享其句柄。
#[derive(Clone)]
pub struct Bandwidth {
    pub(crate) sockets: Arc<socket::Meters>,
    availability: tokio::sync::watch::Sender<()>,
    body: Arc<Mutex<State>>,
    control: Arc<[Mutex<control::Control>; 2]>,
}

impl Bandwidth {
    pub(crate) fn new() -> Self {
        Self {
            sockets: Arc::default(),
            availability: tokio::sync::watch::channel(()).0,
            body: Arc::default(),
            control: Arc::default(),
        }
    }

    /// 只修改本次运行，重启恢复管理端保存的配置。持久化设置请用 controller::Command::SetLimit。
    /// 开启限速从空桶开始。热改保留已结算用量和未结清的许可。
    pub fn set_limit(&self, scope: Scope, limit: Limit) {
        let mut state = self.body.lock().unwrap();
        let b = state.buckets.entry(scope).or_default();
        let gate_changed = (b.limit == Limit::Blocked) != (limit == Limit::Blocked);
        b.update(limit, Instant::now());
        // 动态 Peer 数量没有固定上界。撤销上限后，等最后一份借款结清即可回收。
        if matches!(scope, Scope::Peer(..)) && limit == Limit::Unlimited && b.usage.held == 0 {
            state.buckets.remove(&scope);
        }
        state.reset_round(scope);
        state.wake_next();
        drop(state);
        if gate_changed {
            self.availability.send_replace(());
        }
    }

    // 阻塞开关只通知请求生产方。普通速率调整继续由令牌队列独立唤醒，避免惊群。
    pub(crate) fn availability(&self) -> tokio::sync::watch::Receiver<()> {
        self.availability.subscribe()
    }

    pub(crate) fn sharing_changed(&self) {
        self.availability.send_replace(());
    }

    pub(crate) fn priority(&self, id: TaskId, priority: u8) {
        self.body.lock().unwrap().priority(id, priority);
    }

    pub(crate) fn forget(&self, id: TaskId) {
        let mut state = self.body.lock().unwrap();
        state.priority(id, 0);
        for direction in [Direction::Download, Direction::Upload] {
            state.buckets.remove(&Scope::Task(id, direction));
        }
        crate::task::registry::trim(&mut state.buckets);
    }

    pub(crate) fn blocked(&self, flow: Flow, peer: Option<PeerId>) -> bool {
        let state = self.body.lock().unwrap();
        flow.scopes()
            .into_iter()
            .chain(peer.map(|id| flow.peer(id)))
            .any(|scope| {
                state
                    .buckets
                    .get(&scope)
                    .is_some_and(|b| b.limit == Limit::Blocked)
            })
    }

    /// 查询累计正文统计。Peer 仅在显式设限期间保留统计，任务删除时释放任务桶。
    pub fn usage(&self, scope: Scope) -> Usage {
        let s = self.body.lock().unwrap();
        s.buckets.get(&scope).map(|b| b.usage).unwrap_or_default()
    }

    /// 返回指定作用域内正在排队竞争正文令牌的 I/O 数量。
    /// 已获许可的操作和等待磁盘、窗口或网络就绪的操作不计入。查询不会创建限速桶。
    pub fn waiting(&self, scope: Scope) -> usize {
        self.body.lock().unwrap().waiting(scope)
    }

    // 同一份报告中的各层来自同一时点。只读，不建桶、不补充或预占令牌。
    pub(crate) fn inspect(&self, scopes: &[Scope]) -> Vec<(Limit, Usage, usize)> {
        let state = self.body.lock().unwrap();
        scopes
            .iter()
            .map(|scope| {
                let (limit, usage) = state
                    .buckets
                    .get(scope)
                    .map(|b| (b.limit, b.usage))
                    .unwrap_or_default();
                (limit, usage, state.waiting(*scope))
            })
            .collect()
    }

    pub(crate) async fn transfer(
        &self,
        flow: Flow,
        peer: Option<PeerId>,
        cancel: &Arc<CancellationToken>,
        max: usize,
        before_io: impl Future<Output = io::Result<()>>,
        operation: impl FnOnce(usize) -> io::Result<TransferReport>,
    ) -> io::Result<usize> {
        let mut ticket = Ticket {
            owner: self,
            run: cancel,
            flow,
            peer,
            scheduled: false,
            queued: None,
            grant: 0,
            used: 0,
        };
        loop {
            if cancel.is_cancelled() {
                return Err(io::ErrorKind::Interrupted.into());
            }
            let delay = ticket.try_grant(max);
            if ticket.grant > 0 {
                break;
            }
            wait_for_turn(ticket.queued.as_ref().unwrap(), cancel, delay).await?;
        }
        // 排队期间文件可能变动。复核期间不持调度锁，失败、超时和取消均归还预扣量。
        before_io.await?;
        if cancel.is_cancelled() {
            return Err(io::ErrorKind::Interrupted.into());
        }
        // 执行外部 I/O 时不持有调度锁。错误或取消由 Drop 归还未用额度。
        let report = operation(ticket.grant)?;
        ticket.used = report.charged().min(ticket.grant);
        if report.reported > ticket.used {
            return Err(io::Error::new(
                io::ErrorKind::InvalidData,
                "I/O 超出已授权字节数",
            ));
        }
        Ok(ticket.used)
    }
}

async fn wait_for_turn(
    wake: &Notify,
    cancel: &CancellationToken,
    delay: Option<Duration>,
) -> io::Result<()> {
    let timer = async {
        match delay {
            Some(duration) => tokio::time::sleep(duration).await,
            None => std::future::pending().await,
        }
    };
    tokio::select! {
        _ = cancel.cancelled() => Err(io::ErrorKind::Interrupted.into()),
        _ = wake.notified() => Ok(()),
        _ = timer => Ok(()),
    }
}

struct Ticket<'a> {
    owner: &'a Bandwidth,
    run: &'a Arc<CancellationToken>,
    flow: Flow,
    peer: Option<PeerId>,
    scheduled: bool,
    queued: Option<Arc<Notify>>,
    grant: usize,
    used: usize,
}

impl Ticket<'_> {
    fn try_grant(&mut self, max: usize) -> Option<Duration> {
        let mut s = self.owner.body.lock().unwrap();
        let now = Instant::now();
        if self.queued.is_none() && s.idle() {
            // 无竞争的就绪路径不创建等待对象。
            for scope in self.flow.scopes() {
                s.buckets.entry(scope).or_default().refill(now);
            }
            if let Some(b) = self
                .peer
                .and_then(|id| s.buckets.get_mut(&self.flow.peer(id)))
            {
                b.refill(now);
            }
            self.reserve(&mut s, max);
            if self.grant != 0 {
                return None;
            }
        }
        let token = self.queued.get_or_insert_with(|| {
            let token = Arc::new(Notify::new());
            s.enqueue(self.flow, self.peer, max, token.clone(), self.run, now);
            token
        });
        let allowance = match s.turn(now, token) {
            Ok(n) => n,
            Err(delay) => return delay,
        };
        self.queued = None;
        self.scheduled = true;
        self.reserve(&mut s, max.min(allowance));
        None
    }

    fn reserve(&mut self, s: &mut State, max: usize) {
        let peer_scope = self
            .peer
            .map(|p| self.flow.peer(p))
            .filter(|key| s.buckets.contains_key(key));
        let scopes = self.flow.scopes().into_iter().chain(peer_scope);
        self.grant = scopes
            .clone()
            .fold(max, |n, key| n.min(s.buckets[&key].available()));
        if self.grant == 0 {
            return;
        }
        // I/O 期间可能首次为该 Peer 建桶。只结算实际预扣过的桶。
        if peer_scope.is_none() {
            self.peer = None;
        }
        for scope in scopes {
            s.buckets.get_mut(&scope).unwrap().reserve(self.grant);
        }
    }
}

impl Drop for Ticket<'_> {
    fn drop(&mut self) {
        let mut s = self.owner.body.lock().unwrap();
        if let Some(token) = &self.queued {
            s.cancel(self.flow, token);
        } else if self.grant > 0 {
            let now = Instant::now();
            for scope in self
                .flow
                .scopes()
                .into_iter()
                .chain(self.peer.map(|p| self.flow.peer(p)))
            {
                let b = s.buckets.get_mut(&scope).unwrap();
                b.refill(now);
                b.settle(self.grant, self.used);
                if matches!(scope, Scope::Peer(..))
                    && b.limit == Limit::Unlimited
                    && b.usage.held == 0
                {
                    s.buckets.remove(&scope);
                }
            }
            if self.scheduled {
                s.settle_turn(self.flow, self.run, self.used);
            }
        }
        s.wake_next();
        drop(s);
        // 正文结算早于落盘，重复块或校验失败的流量也应更新会话明细。
        if self.used != 0 {
            self.owner.sockets.activity.task(self.flow.0);
        }
    }
}

#[cfg(test)]
#[test]
fn removing_many_tasks_reclaims_buckets_and_preserves_global_limits() {
    let bandwidth = Bandwidth::new();
    bandwidth.set_limit(Scope::Combined, Limit::Blocked);
    for i in 0..4096 {
        for direction in [Direction::Download, Direction::Upload] {
            bandwidth.set_limit(Scope::Task(TaskId(1, i), direction), Limit::Blocked);
        }
    }
    let peak = bandwidth.body.lock().unwrap().buckets.capacity();
    for i in 0..4096 {
        bandwidth.forget(TaskId(1, i));
    }
    let state = bandwidth.body.lock().unwrap();
    assert_eq!(state.buckets.len(), 1);
    assert_eq!(state.buckets[&Scope::Combined].limit, Limit::Blocked);
    assert!(state.buckets.capacity() < peak / 4);
}
