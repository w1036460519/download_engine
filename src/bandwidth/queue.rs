//! 一个任务在一个方向只有一个轮转位置。局部阻塞时跳过对应流。
use super::{Bucket, Flow, Limit, PeerId, Scope};
use crate::TaskId;
use std::{
    collections::{HashMap, VecDeque},
    sync::{Arc, Weak},
    time::Duration,
};
use tokio::{sync::Notify, time::Instant};
use tokio_util::sync::CancellationToken;

// 上限只约束竞争时的轮转粒度。低速时将基础量缩小到约 10 ms 的可用量。
const QUANTUM: usize = 16 * 1024;

struct Waiter {
    peer: Option<PeerId>,
    demand: usize,
    wake: Arc<Notify>,
}

struct Lane {
    flow: Flow,
    waiters: VecDeque<Waiter>,
    deficit: usize,
    // 同一轮只在一次同步 I/O 结算后才知道还剩多少。其他任务仍可独立推进。
    serving: bool,
}

// 单连接在两次非阻塞 I/O 间短暂离队。只允许同一运行在下一次发放前接续本轮，
// 不持有任务、队列位置或令牌，也不能越过已能推进的等待者。
struct Continuation {
    run: Weak<CancellationToken>,
    remaining: usize,
}

#[derive(Default)]
pub(super) struct State {
    pub buckets: HashMap<Scope, Bucket>,
    pub controls: HashMap<TaskId, Weak<super::ControlQueues>>,
    weights: HashMap<TaskId, usize>,
    queue: VecDeque<Lane>,
    continuation: [Option<Continuation>; 2],
}

impl State {
    pub fn reset_round(&mut self, scope: Scope) {
        for lane in &mut self.queue {
            if lane.flow.scopes().contains(&scope) {
                lane.deficit = 0;
            }
        }
        self.continuation = [None, None];
    }

    pub fn priority(&mut self, id: TaskId, priority: u8) {
        self.continuation = [None, None];
        if priority == 0 {
            self.weights.remove(&id);
        } else {
            self.weights.insert(id, usize::from(priority) + 1);
        }
        for lane in self.queue.iter_mut().filter(|l| l.flow.0 == id) {
            lane.deficit = 0;
        }
        self.wake_next();
    }

    pub fn idle(&self) -> bool {
        self.queue.is_empty()
    }

    // 直接在查询时统计，避免每次入队、撤销都更新五层计数。
    pub fn waiting(&self, scope: Scope) -> usize {
        self.queue
            .iter()
            .map(|lane| match scope {
                Scope::Peer(protocol, peer, direction)
                    if (lane.flow.1, lane.flow.2) == (protocol, direction) =>
                {
                    lane.waiters.iter().filter(|w| w.peer == Some(peer)).count()
                }
                _ if lane.flow.scopes().contains(&scope) => lane.waiters.len(),
                _ => 0,
            })
            .sum()
    }

    pub fn enqueue(
        &mut self,
        flow: Flow,
        peer: Option<PeerId>,
        demand: usize,
        wake: Arc<Notify>,
        run: &Arc<CancellationToken>,
        now: Instant,
    ) {
        let waiter = Waiter { peer, demand, wake };
        if let Some(lane) = self.queue.iter_mut().find(|l| l.flow == flow) {
            lane.waiters.push_back(waiter);
        } else {
            let mut lane = Lane {
                flow,
                waiters: VecDeque::from([waiter]),
                deficit: 0,
                serving: false,
            };
            let previous = self.continuation[flow.2 as usize].take();
            if let Some(turn) = previous
                && turn.run.ptr_eq(&Arc::downgrade(run))
                && self.next(now).is_some_and(|(_, _, delay)| !delay.is_zero())
            {
                lane.deficit = turn.remaining;
                self.queue.push_front(lane);
            } else {
                self.queue.push_back(lane);
            }
        }
    }

    pub fn cancel(&mut self, flow: Flow, token: &Arc<Notify>) {
        if let Some(i) = self.queue.iter().position(|lane| lane.flow == flow) {
            let lane = &mut self.queue[i];
            lane.waiters.retain(|w| !Arc::ptr_eq(token, &w.wake));
            if !lane.serving && lane.waiters.is_empty() {
                self.queue.remove(i);
            }
            if self.queue.is_empty() {
                self.continuation = [None, None];
            }
        }
    }

    // 同一任务的所有连接共享前四层。先检查公共约束，再逐个检查 Peer，
    // 没有显式上限的 Peer 不创建桶，断开大量短连接不会留下持久状态。
    fn next(&mut self, now: Instant) -> Option<(usize, usize, Duration)> {
        let mut first = None;
        for (i, lane) in self.queue.iter().enumerate() {
            if lane.serving {
                continue;
            }
            let shared = lane
                .flow
                .scopes()
                .into_iter()
                .try_fold(Duration::ZERO, |delay, scope| {
                    let b = self.buckets.entry(scope).or_default();
                    b.refill(now);
                    b.wait(1).map(|d| d.max(delay))
                });
            let Some(shared) = shared else {
                continue;
            };
            if first.is_some_and(|(_, _, d)| d <= shared) {
                continue;
            }
            for (j, w) in lane.waiters.iter().enumerate() {
                let mut delay = shared;
                if let Some(b) = w
                    .peer
                    .and_then(|id| self.buckets.get_mut(&lane.flow.peer(id)))
                {
                    b.refill(now);
                    let Some(local) = b.wait(1) else {
                        continue;
                    };
                    delay = delay.max(local);
                }
                if delay.is_zero() {
                    return Some((i, j, delay));
                }
                if first.is_none_or(|(_, _, d)| delay < d) {
                    first = Some((i, j, delay));
                }
                if delay == shared {
                    break;
                }
            }
        }
        first
    }

    pub fn wake_next(&mut self) {
        if let Some((i, j, _)) = self.next(Instant::now()) {
            self.queue[i].waiters[j].wake.notify_one();
        }
    }

    // 权重只能改变一轮的字节数，不能生成令牌。只有共享上限会影响基础轮长。
    fn quantum(&self, flow: Flow, demand: usize) -> usize {
        let mut base = QUANTUM.min(demand) as u64;
        for scope in [Scope::Combined, Scope::Direction(flow.2)] {
            if let Some(Limit::Rate {
                bytes_per_second,
                burst,
            }) = self.buckets.get(&scope).map(|b| b.limit)
            {
                base = base
                    .min(burst.get())
                    .min((bytes_per_second.get() / 100).max(1));
            }
        }
        base as usize * self.weights.get(&flow.0).copied().unwrap_or(1)
    }

    /// 只有当前最早可推进的流需要设置定时器。其他流由结算或配置变更唤醒。
    pub fn turn(&mut self, now: Instant, token: &Arc<Notify>) -> Result<usize, Option<Duration>> {
        let Some((i, j, delay)) = self.next(now) else {
            return Err(None);
        };
        let winner = &self.queue[i].waiters[j].wake;
        if !Arc::ptr_eq(winner, token) {
            // 定时器延迟可能使排在更前面的流也就绪，必须转交唤醒。
            winner.notify_one();
            return Err(None);
        }
        if !delay.is_zero() {
            return Err(Some(delay));
        }
        let flow = self.queue[i].flow;
        if self.buckets[&Scope::Combined].limit == Limit::Unlimited {
            self.continuation[flow.2 as usize] = None;
        } else {
            self.continuation = [None, None];
        }
        let mut competing = false;
        let mut demand = self.queue[i].waiters[j].demand;
        for other in &self.queue {
            if other.flow == flow || other.serving {
                continue;
            }
            if other.flow.2 != flow.2 && self.buckets[&Scope::Combined].limit == Limit::Unlimited {
                continue;
            }
            if !other.flow.scopes().into_iter().all(|scope| {
                let b = self.buckets.entry(scope).or_default();
                b.refill(now);
                b.available() > 0
            }) {
                continue;
            }
            if let Some(w) = other.waiters.iter().find(|w| {
                w.peer
                    .and_then(|p| self.buckets.get_mut(&other.flow.peer(p)))
                    .is_none_or(|b| {
                        b.refill(now);
                        b.available() > 0
                    })
            }) {
                competing = true;
                demand = demand.min(w.demand);
            }
        }
        if !competing {
            self.queue[i].deficit = 0;
        } else if self.queue[i].deficit == 0 {
            self.queue[i].deficit = self.quantum(flow, demand);
        }
        let lane = &mut self.queue[i];
        lane.serving = true;
        lane.waiters.remove(j);
        Ok(if competing { lane.deficit } else { usize::MAX })
    }

    pub fn settle_turn(&mut self, flow: Flow, run: &Arc<CancellationToken>, used: usize) {
        let Some(i) = self.queue.iter().position(|l| l.flow == flow) else {
            return;
        };
        let lane = &mut self.queue[i];
        lane.serving = false;
        lane.deficit = lane.deficit.saturating_sub(used);
        if lane.waiters.is_empty() {
            let remaining = lane.deficit;
            self.queue.remove(i);
            if !self.queue.is_empty() && used > 0 && remaining > 0 {
                self.continuation[flow.2 as usize] = Some(Continuation {
                    run: Arc::downgrade(run),
                    remaining,
                });
            }
            return;
        }
        // 短读写只扣实际字节，空操作让行，避免不可写的连接占住队首。
        if (lane.deficit == 0 || used == 0)
            && let Some(lane) = self.queue.remove(i)
        {
            self.queue.push_back(lane);
        }
    }
}
