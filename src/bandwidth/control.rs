//! 每个方向一个有界的控制报文队列。消息数、报文大小和字节预算同时满足才执行。
use super::{Bandwidth, Bucket, Limit, Usage, wait_for_turn};
use crate::{Direction, Error};
use std::{
    collections::VecDeque,
    io,
    num::{NonZeroU32, NonZeroUsize},
    sync::{Arc, Mutex},
    time::Duration,
};
use tokio::{sync::Notify, time::Instant};
use tokio_util::sync::CancellationToken;

/// 控制消息必须整条提交。首次配置从空桶开始，最大报文不能超过突发容量。
#[derive(Debug, Clone, Copy)]
pub struct ControlBudget {
    pub bytes_per_second: NonZeroU32,
    pub burst_bytes: NonZeroU32,
    pub messages_per_second: NonZeroU32,
    pub burst_messages: NonZeroU32,
    pub max_message: NonZeroU32,
    pub max_waiters: NonZeroUsize,
}

/// 与正文独立的控制流量统计。
#[derive(Debug, Clone, Copy, serde::Serialize)]
pub struct ControlUsage {
    pub messages: Usage,
    pub bytes: Usage,
    pub waiting: usize,
}

#[derive(Default)]
pub(super) struct Control {
    budget: Option<ControlBudget>,
    bytes: Bucket,
    messages: Bucket,
    waiting: VecDeque<Arc<Notify>>,
}

impl Control {
    fn wake(&self) {
        if let Some(next) = self.waiting.front() {
            next.notify_one();
        }
    }
}

impl Bandwidth {
    // 预检固定格式的握手能否装入当前控制预算。实际 I/O 仍需重新竞争令牌。
    pub(crate) fn fits_control(&self, direction: Direction, length: usize) -> bool {
        self.control[direction as usize]
            .lock()
            .unwrap()
            .budget
            .is_some_and(|b| (1..=b.max_message.get() as usize).contains(&length))
    }

    /// 安装或热改控制预算。未设置前拒绝控制消息，配置不合法时保留原有预算。
    pub fn set_control(&self, direction: Direction, budget: ControlBudget) -> Result<(), Error> {
        if budget.max_message > budget.burst_bytes {
            return Err(Error::InvalidInput);
        }
        let mut c = self.control[direction as usize].lock().unwrap();
        let now = Instant::now();
        c.bytes.update(
            Limit::Rate {
                bytes_per_second: budget.bytes_per_second.into(),
                burst: budget.burst_bytes.into(),
            },
            now,
        );
        c.messages.update(
            Limit::Rate {
                bytes_per_second: budget.messages_per_second.into(),
                burst: budget.burst_messages.into(),
            },
            now,
        );
        c.budget = Some(budget);
        c.wake();
        Ok(())
    }

    /// 查询指定方向的控制消息计数、字节和排队数。
    pub fn control_usage(&self, direction: Direction) -> ControlUsage {
        let c = self.control[direction as usize].lock().unwrap();
        ControlUsage {
            messages: c.messages.usage,
            bytes: c.bytes.usage,
            waiting: c.waiting.len(),
        }
    }

    /// 只用于单条控制报文。闭包必须一次非阻塞地提交完整报文，或在未提交时返回错误。
    /// 未配置或报文越界返回 InvalidInput，队列已满返回 WouldBlock，取消返回 Interrupted。
    pub async fn control_message(
        &self,
        direction: Direction,
        length: usize,
        cancel: &CancellationToken,
        try_io: impl FnOnce() -> io::Result<()>,
    ) -> io::Result<()> {
        let mut request = Message {
            owner: &self.control[direction as usize],
            length,
            queued: None,
            held: false,
            sent: false,
        };
        loop {
            if cancel.is_cancelled() {
                return Err(io::ErrorKind::Interrupted.into());
            }
            let delay = request.acquire()?;
            if request.held {
                break;
            }
            wait_for_turn(request.queued.as_ref().unwrap(), cancel, delay).await?;
        }
        if cancel.is_cancelled() {
            return Err(io::ErrorKind::Interrupted.into());
        }
        try_io()?;
        request.sent = true;
        Ok(())
    }
}

struct Message<'a> {
    owner: &'a Mutex<Control>,
    length: usize,
    queued: Option<Arc<Notify>>,
    held: bool,
    sent: bool,
}

impl Message<'_> {
    fn acquire(&mut self) -> io::Result<Option<Duration>> {
        let mut c = self.owner.lock().unwrap();
        let budget = c.budget.ok_or(io::ErrorKind::InvalidInput)?;
        if self.length == 0 || self.length > budget.max_message.get() as usize {
            return Err(io::ErrorKind::InvalidInput.into());
        }
        if self.queued.is_none() && c.waiting.len() >= budget.max_waiters.get() {
            return Err(io::ErrorKind::WouldBlock.into());
        }
        let wake = self.queued.get_or_insert_with(|| {
            let n = Arc::new(Notify::new());
            c.waiting.push_back(n.clone());
            n
        });
        // 先来先发。不能让小报文连续消耗令牌，导致合法大报文永久等待。
        if !c
            .waiting
            .front()
            .is_some_and(|first| Arc::ptr_eq(first, wake))
        {
            return Ok(None);
        }
        let now = Instant::now();
        c.bytes.refill(now);
        c.messages.refill(now);
        let delay = c
            .bytes
            .wait(self.length)
            .zip(c.messages.wait(1))
            .map(|(a, b)| a.max(b));
        if delay == Some(Duration::ZERO) {
            c.bytes.reserve(self.length);
            c.messages.reserve(1);
            self.held = true;
            self.queued = None;
            c.waiting.pop_front();
            c.wake();
        }
        Ok(delay)
    }
}

impl Drop for Message<'_> {
    fn drop(&mut self) {
        let mut c = self.owner.lock().unwrap();
        if let Some(token) = &self.queued {
            c.waiting.retain(|w| !Arc::ptr_eq(w, token));
        } else if self.held {
            let now = Instant::now();
            c.bytes.refill(now);
            c.messages.refill(now);
            let used = usize::from(self.sent);
            c.bytes.settle(self.length, self.length * used);
            c.messages.settle(1, used);
        } else {
            return;
        }
        c.wake();
    }
}
