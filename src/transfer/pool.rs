//! 锁内只检查和变更计数。宿主按任务唤醒最早能拿齐资源的请求。
use super::{Demand, DiskId, DiskUsage, WindowConfig, WindowUsage};
use crate::{Error, TaskId, controller::Lease};
use std::{
    collections::{BTreeMap, HashMap, VecDeque},
    sync::{Arc, Mutex},
};
use tokio::sync::Notify;

#[derive(Clone)]
pub(crate) struct Pool(Arc<Mutex<State>>);

#[derive(Default)]
struct Task {
    reserved: usize,
    requests: usize,
    writes: BTreeMap<u64, u64>,
}

struct Waiter {
    demand: Demand,
    wake: Arc<Notify>,
}

struct State {
    limits: WindowConfig,
    task_scoped: bool,
    bound: usize,
    usage: WindowUsage,
    tasks: HashMap<TaskId, Task>,
    disks: HashMap<DiskId, DiskUsage>,
    waiting: VecDeque<Waiter>,
}

impl State {
    fn check(&self, d: &Demand) -> Result<(), Error> {
        let limits = self.limits;
        if d.bytes > limits.bytes || (!self.task_scoped && d.bytes > limits.disk_high) {
            return Err(Error::InvalidInput);
        }
        if let Some(task) = self.tasks.get(&d.task) {
            if d.download
                && task
                    .writes
                    .range(..d.range.end)
                    .next_back()
                    .is_some_and(|(_, end)| *end > d.range.start)
            {
                return Err(Error::Conflict);
            }
            if self.task_scoped {
                // 释放请求名额时，已收到但尚未写完的缓冲仍占字节。
                if d.bytes > limits.bytes - task.reserved {
                    return Err(Error::Busy);
                }
            } else if task.requests >= limits.task_requests {
                return Err(Error::Busy);
            }
        }
        if self.task_scoped {
            return Ok(());
        }
        if self.usage.requests >= limits.requests || d.bytes > limits.bytes - self.usage.bytes {
            return Err(Error::Busy);
        }
        if let Some(disk) = self.disks.get(&d.disk)
            && (disk.throttled
                || disk.jobs >= limits.disk_jobs
                || d.bytes > limits.disk_high - disk.bytes)
        {
            return Err(Error::Busy);
        }
        Ok(())
    }

    fn next(&self, task: TaskId) -> Option<usize> {
        // 发生冲突时也要唤醒等待者，令其及时得到错误而非一直等到截止时间。
        self.waiting.iter().position(|w| {
            (!self.task_scoped || w.demand.task == task)
                && self.check(&w.demand) != Err(Error::Busy)
        })
    }

    fn wake(&self, task: TaskId) {
        if let Some(i) = self.next(task) {
            self.waiting[i].wake.notify_one();
        }
    }

    fn acquire(&mut self, d: &Demand) {
        self.usage.requests += 1;
        self.usage.bytes += d.bytes;
        let task = self.tasks.entry(d.task).or_default();
        task.reserved += d.bytes;
        task.requests += 1;
        if d.download {
            task.writes.insert(d.range.start, d.range.end);
        }
        // 任务窗口只保留内存和区间，等待对端响应时没有磁盘作业。
        if self.task_scoped {
            return;
        }
        let disk = self.disks.entry(d.disk).or_default();
        disk.jobs += 1;
        disk.bytes += d.bytes;
        disk.throttled = disk.bytes >= self.limits.disk_high;
    }

    fn received(&mut self, task: TaskId) {
        self.usage.requests -= 1;
        let state = self.tasks.get_mut(&task).unwrap();
        state.requests -= 1;
        if state.reserved == 0 && state.requests == 0 && state.writes.is_empty() {
            self.tasks.remove(&task);
        }
    }
}

impl Pool {
    // 运行时启动调度器前选择一次，之后各任务独立排队并共用自身上下行字节额度。
    pub(crate) fn scope_by_task(&self) {
        self.0.lock().unwrap().task_scoped = true;
    }

    pub(crate) fn task_scoped(&self) -> bool {
        self.0.lock().unwrap().task_scoped
    }

    pub(crate) fn max_request_bytes(&self) -> usize {
        let s = self.0.lock().unwrap();
        if s.task_scoped {
            s.limits.bytes
        } else {
            s.limits.bytes.min(s.limits.disk_high)
        }
    }

    pub fn same(&self, other: &Self) -> bool {
        Arc::ptr_eq(&self.0, &other.0)
    }
    pub fn new(limits: WindowConfig, bound: usize) -> Result<Self, Error> {
        if limits.requests == 0
            || limits.task_requests == 0
            || limits.bytes == 0
            || limits.disk_jobs == 0
            || limits.disk_high <= limits.disk_low
        {
            return Err(Error::InvalidInput);
        }
        Ok(Self(Arc::new(Mutex::new(State {
            limits,
            task_scoped: false,
            bound,
            usage: WindowUsage::default(),
            disks: HashMap::new(),
            tasks: HashMap::new(),
            waiting: VecDeque::new(),
        }))))
    }

    pub fn usage(&self) -> WindowUsage {
        let s = self.0.lock().unwrap();
        WindowUsage {
            waiting: s.waiting.len(),
            ..s.usage
        }
    }

    pub fn disk(&self, id: DiskId) -> DiskUsage {
        self.0
            .lock()
            .unwrap()
            .disks
            .get(&id)
            .copied()
            .unwrap_or_default()
    }

    pub(super) fn try_claim(&self, d: &Demand) -> Result<(), Error> {
        let mut s = self.0.lock().unwrap();
        s.check(d)?;
        if s.next(d.task).is_some() {
            return Err(Error::Busy);
        }
        s.acquire(d);
        Ok(())
    }

    pub(super) async fn claim(&self, lease: &Lease, d: &Demand) -> Result<(), Error> {
        let mut ticket = Ticket {
            pool: self,
            task: d.task,
            wake: Arc::new(Notify::new()),
            queued: false,
        };
        loop {
            if lease.is_cancelled() {
                return Err(Error::Stale);
            }
            if ticket.acquire(d)? {
                return Ok(());
            }
            tokio::select! {
                _ = lease.cancelled() => return Err(Error::Stale),
                _ = ticket.wake.notified() => {},
            }
        }
    }

    pub(super) fn received(&self, id: TaskId) {
        let mut s = self.0.lock().unwrap();
        s.received(id);
        s.wake(id);
    }

    pub(super) fn release(&self, d: &Demand, in_flight: bool) {
        let mut s = self.0.lock().unwrap();
        {
            let task = s.tasks.get_mut(&d.task).unwrap();
            task.reserved -= d.bytes;
            if d.download {
                task.writes.remove(&d.range.start);
            }
            if task.reserved == 0 && task.requests == 0 && task.writes.is_empty() {
                s.tasks.remove(&d.task);
            }
        }
        if in_flight {
            s.received(d.task);
        }
        s.usage.bytes -= d.bytes;
        if !s.task_scoped {
            let low = s.limits.disk_low;
            let disk = s.disks.get_mut(&d.disk).unwrap();
            disk.jobs -= 1;
            disk.bytes -= d.bytes;
            if disk.bytes <= low {
                disk.throttled = false;
            }
            if disk.jobs == 0 {
                s.disks.remove(&d.disk);
            }
        }
        s.wake(d.task);
    }
}

struct Ticket<'a> {
    pool: &'a Pool,
    task: TaskId,
    wake: Arc<Notify>,
    queued: bool,
}

impl Ticket<'_> {
    fn acquire(&mut self, d: &Demand) -> Result<bool, Error> {
        let mut s = self.pool.0.lock().unwrap();
        let available = match s.check(d) {
            Ok(()) => true,
            Err(Error::Busy) => false,
            Err(error) => return Err(error),
        };
        if available {
            let next = s.next(d.task);
            if next.is_none() || next.is_some_and(|i| Arc::ptr_eq(&s.waiting[i].wake, &self.wake)) {
                if let Some(i) = next {
                    s.waiting.remove(i);
                }
                self.queued = false;
                s.acquire(d);
                s.wake(d.task);
                return Ok(true);
            }
        }
        if !self.queued {
            if s.waiting.len() >= s.bound
                && (!s.task_scoped
                    || s.waiting.iter().filter(|w| w.demand.task == d.task).count() >= s.bound)
            {
                return Err(Error::Busy);
            }
            s.waiting.push_back(Waiter {
                demand: d.clone(),
                wake: self.wake.clone(),
            });
            self.queued = true;
        }
        Ok(false)
    }
}

impl Drop for Ticket<'_> {
    fn drop(&mut self) {
        if self.queued {
            let mut s = self.pool.0.lock().unwrap();
            s.waiting.retain(|w| !Arc::ptr_eq(&w.wake, &self.wake));
            s.wake(self.task);
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn task_windows_hold_bytes_through_write_and_skip_other_tasks_queue() {
        let pool = Pool::new(
            WindowConfig {
                requests: 1,
                task_requests: 1,
                bytes: 8,
                disk_jobs: 1,
                disk_high: 4,
                disk_low: 1,
            },
            1,
        )
        .unwrap();
        pool.scope_by_task();
        let a = Demand {
            task: TaskId(1, 1),
            disk: DiskId(1),
            download: true,
            range: 0..8,
            bytes: 8,
        };
        let b = Demand {
            task: TaskId(1, 2),
            ..a.clone()
        };
        let upload = Demand {
            download: false,
            ..a.clone()
        };
        pool.try_claim(&a).unwrap();
        assert_eq!(pool.disk(a.disk), DiskUsage::default());
        pool.received(a.task);
        assert_eq!(pool.try_claim(&a), Err(Error::Conflict));
        assert_eq!(pool.try_claim(&upload), Err(Error::Busy));
        let mut waiter = Ticket {
            pool: &pool,
            task: a.task,
            wake: Arc::default(),
            queued: false,
        };
        assert!(!waiter.acquire(&upload).unwrap());
        pool.release(&a, false);
        // A 已可继续但尚未被轮询，B 不应等它。
        pool.try_claim(&b).unwrap();
        assert!(waiter.acquire(&upload).unwrap());
        assert_eq!(pool.usage().bytes, 16);
        assert_eq!(pool.disk(a.disk), DiskUsage::default());
        pool.release(&b, true);
        pool.received(a.task);
        pool.release(&upload, false);
        assert_eq!(pool.usage(), WindowUsage::default());
        assert!(pool.0.lock().unwrap().tasks.is_empty());
    }
}
