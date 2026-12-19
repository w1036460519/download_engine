//! 锁内只检查和变更计数。每次唤醒最早能拿齐资源的请求，不让慢盘挡住其他盘。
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
    requests: usize,
    writes: BTreeMap<u64, u64>,
}

struct Waiter {
    demand: Demand,
    wake: Arc<Notify>,
}

struct State {
    limits: WindowConfig,
    bound: usize,
    usage: WindowUsage,
    tasks: HashMap<TaskId, Task>,
    disks: HashMap<DiskId, DiskUsage>,
    waiting: VecDeque<Waiter>,
}

impl State {
    fn check(&self, d: &Demand) -> Result<(), Error> {
        let limits = self.limits;
        if d.bytes > limits.disk_high || d.bytes > limits.bytes {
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
            if task.requests >= limits.task_requests {
                return Err(Error::Busy);
            }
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

    fn next(&self) -> Option<usize> {
        // 发生冲突时也要唤醒等待者，令其及时得到错误而非一直等到截止时间。
        self.waiting
            .iter()
            .position(|w| self.check(&w.demand) != Err(Error::Busy))
    }

    fn wake(&self) {
        if let Some(i) = self.next() {
            self.waiting[i].wake.notify_one();
        }
    }

    fn acquire(&mut self, d: &Demand) {
        self.usage.requests += 1;
        self.usage.bytes += d.bytes;
        let task = self.tasks.entry(d.task).or_default();
        task.requests += 1;
        if d.download {
            task.writes.insert(d.range.start, d.range.end);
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
        if state.requests == 0 && state.writes.is_empty() {
            self.tasks.remove(&task);
        }
    }
}

impl Pool {
    pub(crate) fn max_request_bytes(&self) -> usize {
        let limits = self.0.lock().unwrap().limits;
        limits.bytes.min(limits.disk_high)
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
        if s.next().is_some() {
            return Err(Error::Busy);
        }
        s.acquire(d);
        Ok(())
    }

    pub(super) async fn claim(&self, lease: &Lease, d: &Demand) -> Result<(), Error> {
        let mut ticket = Ticket {
            pool: self,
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
        s.wake();
    }

    pub(super) fn release(&self, d: &Demand, in_flight: bool) {
        let mut s = self.0.lock().unwrap();
        if d.download {
            let task = s.tasks.get_mut(&d.task).unwrap();
            task.writes.remove(&d.range.start);
            if task.requests == 0 && task.writes.is_empty() {
                s.tasks.remove(&d.task);
            }
        }
        if in_flight {
            s.received(d.task);
        }
        s.usage.bytes -= d.bytes;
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
        s.wake();
    }
}

struct Ticket<'a> {
    pool: &'a Pool,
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
            let next = s.next();
            if next.is_none() || next.is_some_and(|i| Arc::ptr_eq(&s.waiting[i].wake, &self.wake)) {
                if let Some(i) = next {
                    s.waiting.remove(i);
                }
                self.queued = false;
                s.acquire(d);
                s.wake();
                return Ok(true);
            }
        }
        if !self.queued {
            if s.waiting.len() >= s.bound {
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
            s.wake();
        }
    }
}
