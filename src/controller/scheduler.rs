//! 只对已就绪的正文操作分配名额。远端排队和后台发现不进入本队列。
use super::{Slots, Target, metrics::Samples};
use crate::storage::TaskWriters;
use crate::{Direction, Engine, Error, Protocol, Run, TaskId};
use std::{
    collections::{HashMap, HashSet, VecDeque},
    ops::Range,
    sync::{Arc, Weak},
};
use tokio::sync::{Mutex, Notify, OwnedMutexGuard, oneshot};

/// 一次就绪工作的使用权。克隆可用于同一下载的多个连接或同一上传请求的分段发送。
/// 不再就绪时释放所有副本，最后一个副本退出才会归还名额。
#[derive(Clone)]
pub struct Lease {
    // Rust 依照字段声明顺序释放。控制器被唤醒时 Run 对旧一轮的引用必须已经释放。
    pub(crate) run: Run,
    pub(crate) pool: crate::transfer::Pool,
    slot: Arc<TransferSlot>,
}

impl Lease {
    /// 同一任务的下载连接排队写盘。等待时不占用全局磁盘名额，也不阻塞 Tokio 线程。
    pub(super) async fn writers(&self) -> Result<OwnedMutexGuard<TaskWriters>, Error> {
        // 探测和上传没有写权限。
        let writers = self.slot.writers.as_ref().ok_or(Error::InvalidInput)?;
        tokio::select! {
            biased;
            _ = self.cancelled() => Err(Error::Stale),
            guard = writers.clone().lock_owned() => Ok(guard),
        }
    }

    /// 取消时只等待在途写入并同步已经落到文件接口的尾部，不允许再写新数据。
    pub(super) async fn draining_writers(&self) -> Result<OwnedMutexGuard<TaskWriters>, Error> {
        Ok(self
            .slot
            .writers
            .as_ref()
            .ok_or(Error::InvalidInput)?
            .clone()
            .lock_owned()
            .await)
    }

    pub(super) fn belongs_to(&self, pool: &crate::transfer::Pool) -> bool {
        self.pool.same(pool)
    }
    /// 绑定协议内稳定的来源编号，同一来源的多个连接共用 Peer 上限。
    pub fn with_peer(mut self, peer: crate::PeerId) -> Self {
        self.run = self.run.with_peer(peer);
        self
    }

    /// 检查本次工作的正文是否被显式禁用。
    pub fn is_blocked(&self) -> bool {
        self.run.is_blocked()
    }

    /// 返回该轮是否已经停止，停止后不能再提交数据。
    pub fn is_cancelled(&self) -> bool {
        self.run.is_cancelled()
    }

    /// 等待任务、所属协议、全局暂停或分享目标触发的撤销。
    pub async fn cancelled(&self) {
        self.run.cancelled().await
    }
}

pub(super) struct Release(pub Arc<Notify>);

/// 下载名额由同一任务的所有在途请求共享。最后一次写盘结束并归还名额时释放文件。
struct TransferSlot {
    // 任务内共用一个 Tokio 互斥锁，同时提供单个写许可和可变文件游标的所有权。
    writers: Option<Arc<Mutex<TaskWriters>>>,
    _release: Release,
}

// 准备阶段不占正文名额，但暂停和删除必须等 DNS、握手和响应头处理退出。
pub(crate) struct Probe(Lease);

impl Probe {
    pub(crate) fn run(&self) -> &Run {
        &self.0.run
    }

    // GET 可能立即带回正文。发出前先保留首个接收窗口，不得凭准备阶段的许可写盘。
    pub(crate) async fn reserve(
        &self,
        disk: crate::transfer::DiskId,
        range: Range<u64>,
        deadline: tokio::time::Instant,
    ) -> Result<crate::transfer::RequestLease, Error> {
        self.0.reserve(disk, range, deadline).await
    }
}

impl Drop for Release {
    fn drop(&mut self) {
        self.0.notify_one();
    }
}

struct Active {
    task: TaskId,
    protocol: Protocol,
    direction: Direction,
    lease: Weak<TransferSlot>,
}

pub(super) struct Request {
    pub task: TaskId,
    pub upload: Option<Range<u64>>,
    pub reply: oneshot::Sender<Result<Lease, Error>>,
}

impl Request {
    fn direction(&self) -> Direction {
        if self.upload.is_some() {
            Direction::Upload
        } else {
            Direction::Download
        }
    }
}

struct Candidate {
    request: Request,
    protocol: Protocol,
    queued_at: u128,
}

#[derive(Default)]
pub(super) struct Gates {
    pub all: bool,
    pub protocols: HashSet<Protocol>,
}

impl Gates {
    pub fn blocked(&self, p: Protocol) -> bool {
        self.all || self.protocols.contains(&p)
    }
}

pub(super) struct Scheduler {
    pub(super) pool: crate::transfer::Pool,
    pub gates: Gates,
    pub slots: Slots,
    pub priority: HashMap<TaskId, u8>,
    active: Vec<Active>,
    probes: Vec<Active>,
    waiting: VecDeque<Candidate>,
    // 只按名额实际发放次数计算等待，避免用墙钟和系统时间调整影响优先级。
    turns: [u128; 2],
    last_upload: HashMap<TaskId, u128>,
    bound: usize,
    changed: Arc<Notify>,
}

impl Scheduler {
    pub fn new(
        slots: Slots,
        bound: usize,
        changed: Arc<Notify>,
        pool: crate::transfer::Pool,
    ) -> Self {
        Self {
            pool,
            slots,
            bound,
            changed,
            gates: Gates::default(),
            priority: HashMap::new(),
            active: Vec::new(),
            probes: Vec::new(),
            waiting: VecDeque::new(),
            turns: [0; 2],
            last_upload: HashMap::new(),
        }
    }

    pub fn probe(&mut self, run: Run) -> Result<Probe, Error> {
        if self.probes.len() >= self.bound
            && (!self.pool.task_scoped()
                || self
                    .probes
                    .iter()
                    .filter(|p| p.task == run.task_id())
                    .count()
                    >= self.bound)
        {
            return Err(Error::Busy);
        }
        let slot = Arc::new(TransferSlot {
            writers: None,
            _release: Release(self.changed.clone()),
        });
        self.probes.push(Active {
            task: run.task_id(),
            protocol: run.protocol(),
            direction: Direction::Download,
            lease: Arc::downgrade(&slot),
        });
        Ok(Probe(Lease {
            run,
            pool: self.pool.clone(),
            slot,
        }))
    }

    pub fn active(&self, target: Target, only_upload: bool) -> bool {
        self.active.iter().chain(&self.probes).any(|a| {
            (!only_upload || a.direction == Direction::Upload)
                && target.matches(a.task, a.protocol)
                && a.lease.strong_count() > 0
        })
    }

    pub fn usage(&self) -> Slots {
        let mut counts = Slots {
            downloads: 0,
            uploads: 0,
        };
        for a in &self.active {
            if a.lease.strong_count() == 0 {
                continue;
            }
            match a.direction {
                Direction::Download => counts.downloads += 1,
                Direction::Upload => counts.uploads += 1,
            }
        }
        counts
    }

    pub fn enqueue(&mut self, e: &Engine, r: Request) {
        if self.waiting.len() >= self.bound {
            self.waiting.retain(|c| !c.request.reply.is_closed());
        }
        let validation = e.snapshot(r.task).and_then(|s| {
            if self.gates.blocked(s.protocol) {
                return Err(Error::Paused);
            }
            e.check_work(r.task, r.upload.as_ref())?;
            if self.waiting.len() >= self.bound
                && (!self.pool.task_scoped()
                    || self
                        .waiting
                        .iter()
                        .filter(|c| c.request.task == r.task)
                        .count()
                        >= self.bound)
            {
                return Err(Error::Busy);
            }
            Ok(s.protocol)
        });
        match validation {
            Ok(protocol) => self.waiting.push_back(Candidate {
                queued_at: self.turns[r.direction() as usize],
                protocol,
                request: r,
            }),
            Err(error) => {
                let _ = r.reply.send(Err(error));
            }
        }
    }

    pub fn reap(&mut self, mut upload_ended: impl FnMut(TaskId)) -> bool {
        let before = self.probes.len() + self.active.len();
        self.probes.retain(|a| a.lease.strong_count() != 0);
        self.active.retain(|a| {
            let active = a.lease.strong_count() != 0;
            if !active && a.direction == Direction::Upload {
                upload_ended(a.task);
            }
            active
        });
        before != self.probes.len() + self.active.len()
    }

    pub fn close(&mut self) {
        for candidate in self.waiting.drain(..) {
            let _ = candidate.request.reply.send(Err(Error::Closed));
        }
    }

    pub fn forget(&mut self, id: TaskId) {
        self.priority.remove(&id);
        self.last_upload.remove(&id);
    }

    pub(super) fn prune(&mut self, e: &Engine) {
        for _ in 0..self.waiting.len() {
            let Some(c) = self.waiting.pop_front() else {
                break;
            };
            if c.request.reply.is_closed() {
                continue;
            }
            let check = if self.gates.blocked(c.protocol) {
                Err(Error::Paused)
            } else {
                e.check_work(c.request.task, c.request.upload.as_ref())
            };
            if let Err(err) = check {
                let _ = c.request.reply.send(Err(err));
            } else {
                self.waiting.push_back(c);
            }
        }
    }

    // 多连接复用同一下载名额。上传每次以一个对端请求作为可轮换的工作单元。
    fn download_slot(&self, id: TaskId) -> Option<Arc<TransferSlot>> {
        self.active
            .iter()
            .filter(|a| a.task == id && a.direction == Direction::Download)
            .find_map(|a| a.lease.upgrade())
    }

    fn pick(&self) -> Option<usize> {
        let counts = self.usage();
        let scoped = self.pool.task_scoped();
        let mut best = None;
        for (i, c) in self.waiting.iter().enumerate() {
            let id = c.request.task;
            let upload = c.request.upload.is_some();
            if upload
                && counts.uploads >= self.slots.uploads
                && (!scoped
                    || self
                        .active
                        .iter()
                        .filter(|a| {
                            a.task == id
                                && a.direction == Direction::Upload
                                && a.lease.strong_count() != 0
                        })
                        .count()
                        >= self.slots.uploads)
            {
                continue;
            }
            if !upload
                && counts.downloads >= self.slots.downloads
                && self.download_slot(id).is_none()
            {
                continue;
            }
            let priority = self.priority.get(&id).copied().unwrap_or(0);
            // 上传任务服务过后从该轮重新计等待时间。一个任务预先排入
            // 大量旧请求，也不能挤掉其他同优先级任务的下一轮。
            let last = if upload {
                self.last_upload.get(&id).copied().unwrap_or(0)
            } else {
                0
            };
            let turns = self.turns[c.request.direction() as usize];
            let score = (
                turns - c.queued_at.max(last) + u128::from(priority),
                std::cmp::Reverse(last),
            );
            if best.is_none_or(|(_, previous)| score > previous) {
                best = Some((i, score));
            }
        }
        best.map(|(i, _)| i)
    }

    /// 只有真正轮到、且有空闲名额的任务才进入文件准备。完成后重新检查队列中的授权。
    pub fn dispatch(&mut self, e: &mut Engine, metrics: &mut Samples) -> Option<TaskId> {
        self.prune(e);
        while let Some(i) = self.pick() {
            let task = self.waiting[i].request.task;
            if e.needs_prepare(task) {
                return Some(task);
            }
            let Some(c) = self.waiting.remove(i) else {
                break;
            };
            let direction = c.request.direction();
            let Request {
                task,
                upload,
                reply,
            } = c.request;
            if reply.is_closed() {
                continue;
            }
            let existing = if direction == Direction::Download {
                self.download_slot(task)
            } else {
                None
            };
            // pick 和实际获取名额之间，其他线程可能恰好释放了最后一个副本。
            if direction == Direction::Download
                && existing.is_none()
                && self.usage().downloads >= self.slots.downloads
            {
                self.waiting.push_front(Candidate {
                    request: Request {
                        task,
                        upload,
                        reply,
                    },
                    protocol: c.protocol,
                    queued_at: c.queued_at,
                });
                continue;
            }
            let result = match upload {
                Some(range) => e.upload(task, range),
                None => e.download(task),
            };
            let mut run = match result {
                Ok(run) => run,
                Err(error) => {
                    let _ = reply.send(Err(error));
                    continue;
                }
            };
            run.changed = Some(self.changed.clone());
            let new_slot = existing.is_none();
            let slot = existing.unwrap_or_else(|| {
                let slot = Arc::new(TransferSlot {
                    writers: (direction == Direction::Download)
                        .then(|| Arc::new(Mutex::new(TaskWriters::default()))),
                    _release: Release(self.changed.clone()),
                });
                self.active.push(Active {
                    task,
                    protocol: c.protocol,
                    direction,
                    lease: Arc::downgrade(&slot),
                });
                slot
            });
            // 在交出正文许可前建立基线，避免快速传输早于首次定时采样。
            if new_slot {
                metrics.begin(task, direction);
            }
            if reply
                .send(Ok(Lease {
                    run,
                    pool: self.pool.clone(),
                    slot,
                }))
                .is_ok()
                && new_slot
            {
                e.events.publish();
                let turns = &mut self.turns[direction as usize];
                *turns += 1;
                if direction == Direction::Upload {
                    self.last_upload.insert(task, *turns);
                }
            }
        }
        None
    }

    pub fn fail_waiters(&mut self, id: TaskId, error: Error) {
        for _ in 0..self.waiting.len() {
            let Some(candidate) = self.waiting.pop_front() else {
                break;
            };
            if candidate.request.task == id {
                let _ = candidate.request.reply.send(Err(error));
            } else {
                self.waiting.push_back(candidate);
            }
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::{
        TaskKey,
        transfer::{Pool, WindowConfig},
    };
    use futures_util::FutureExt;

    #[tokio::test]
    async fn writers_are_exclusive_per_task_and_released_with_the_last_lease() {
        for protocol in [Protocol::Bt, Protocol::Http, Protocol::Ed2k] {
            check_writers(protocol).await;
        }
    }

    async fn check_writers(protocol: Protocol) {
        let mut engine = Engine::default();
        let mut add = |name: &str| {
            engine
                .add(
                    TaskKey {
                        protocol,
                        fingerprint: name.into(),
                        destination: name.into(),
                    },
                    10,
                    false,
                )
                .unwrap()
        };
        let (task, other) = (add("a"), add("b"));
        let pool = Pool::new(
            WindowConfig {
                requests: 4,
                task_requests: 2,
                bytes: 128,
                disk_jobs: 2,
                disk_high: 64,
                disk_low: 32,
            },
            4,
        )
        .unwrap();
        let mut scheduler = Scheduler::new(
            Slots {
                downloads: 2,
                uploads: 1,
            },
            4,
            Arc::new(Notify::new()),
            pool,
        );
        let mut metrics = Samples::default();
        let mut acquire = |task| {
            let (reply, mut rx) = oneshot::channel();
            scheduler.enqueue(
                &engine,
                Request {
                    task,
                    upload: None,
                    reply,
                },
            );
            scheduler.dispatch(&mut engine, &mut metrics);
            rx.try_recv().unwrap().unwrap()
        };
        let a = acquire(task);
        let b = acquire(task);
        let c = acquire(other);
        let writers = Arc::downgrade(a.slot.writers.as_ref().unwrap());
        let writing = a.writers().await.unwrap();
        // A 正在写盘时 B 必须等待，另一任务的 C 可以立即写入。
        assert!(b.writers().now_or_never().is_none());
        assert!(c.writers().now_or_never().unwrap().is_ok());
        // 阻塞作业失败时，返回错误也必须释放许可，同一任务可立即重试。
        let failed = tokio::task::spawn_blocking(move || {
            let _writers = writing;
            Err::<(), _>(Error::Storage)
        })
        .await
        .unwrap();
        assert_eq!(failed, Err(Error::Storage));
        drop(a);
        let writing = b
            .writers()
            .now_or_never()
            .expect("写入失败后应立即归还许可")
            .unwrap();
        {
            let mut waiting = std::pin::pin!(b.writers());
            assert!(waiting.as_mut().now_or_never().is_none());
            engine.pause(task).unwrap();
            assert!(matches!(waiting.await, Err(Error::Stale)));
        }
        drop(writing);
        drop(b);
        assert!(writers.upgrade().is_none());
    }
}
