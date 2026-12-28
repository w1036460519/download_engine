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

/// 首次配置从空桶开始。单次申请不能超过突发容量，普通控制消息必须整条提交。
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
    // 同一任务入站、出站和发现共用控制报文预算。正文仍使用用户配置的带宽层级。
    pub(crate) fn for_task(&self, id: crate::TaskId) -> Self {
        let mut state = self.body.lock().unwrap();
        if let Some(control) = state.controls.get(&id).and_then(|queues| queues.upgrade()) {
            return Self {
                control,
                ..self.clone()
            };
        }
        let task = Self {
            control: Arc::default(),
            ..self.clone()
        };
        for dir in [Direction::Download, Direction::Upload] {
            if let Some(budget) = self.control[dir as usize].lock().unwrap().budget {
                task.set_control(dir, budget).expect("已通过控制预算校验");
            }
        }
        state.controls.insert(id, Arc::downgrade(&task.control));
        task
    }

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
        let mut request = Message::new(&self.control[direction as usize], length, Part::Whole);
        request.reserve(cancel).await?;
        try_io()?;
        request.sent = true;
        Ok(())
    }

    /// 仅供协议已独立校验总长度的流式控制帧。首段扣一条消息，每段重新排队竞争字节。
    pub(crate) fn control_frame(&self, direction: Direction, length: usize) -> ControlFrame<'_> {
        ControlFrame {
            owner: &self.control[direction as usize],
            remaining: 0..length,
            cancel: CancellationToken::new(),
        }
    }
}

pub(crate) struct ControlFrame<'a> {
    owner: &'a Mutex<Control>,
    remaining: std::ops::Range<usize>,
    cancel: CancellationToken,
}

impl ControlFrame<'_> {
    /// 返回本次获准的帧内字节区间。和单条流式控制消息一样，按获准长度计费。
    pub(crate) async fn next(&mut self) -> io::Result<Option<std::ops::Range<usize>>> {
        if self.remaining.is_empty() {
            return Ok(None);
        }
        let start = self.remaining.start;
        let part = if start == 0 { Part::First } else { Part::Tail };
        let mut request = Message::new(self.owner, self.remaining.len(), part);
        request.reserve(&self.cancel).await?;
        request.sent = true;
        self.remaining.start += request.length;
        Ok(Some(start..self.remaining.start))
    }
}

#[derive(Clone, Copy, PartialEq)]
enum Part {
    Whole,
    First,
    Tail,
}

struct Message<'a> {
    owner: &'a Mutex<Control>,
    length: usize,
    part: Part,
    queued: Option<Arc<Notify>>,
    held: bool,
    sent: bool,
}

impl<'a> Message<'a> {
    fn new(owner: &'a Mutex<Control>, length: usize, part: Part) -> Self {
        Self {
            owner,
            length,
            part,
            queued: None,
            held: false,
            sent: false,
        }
    }

    async fn reserve(&mut self, cancel: &CancellationToken) -> io::Result<()> {
        loop {
            if cancel.is_cancelled() {
                return Err(io::ErrorKind::Interrupted.into());
            }
            let delay = self.acquire()?;
            if self.held {
                break;
            }
            wait_for_turn(self.queued.as_ref().unwrap(), cancel, delay).await?;
        }
        if cancel.is_cancelled() {
            return Err(io::ErrorKind::Interrupted.into());
        }
        Ok(())
    }

    fn message_count(&self) -> usize {
        usize::from(self.part != Part::Tail)
    }

    fn acquire(&mut self) -> io::Result<Option<Duration>> {
        let mut c = self.owner.lock().unwrap();
        let budget = c.budget.ok_or(io::ErrorKind::InvalidInput)?;
        // 排队期间热改上限，只允许可分段帧缩短本次申请，普通消息仍须整条通过。
        if self.part != Part::Whole {
            self.length = self.length.min(budget.max_message.get() as usize);
        }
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
            .zip(c.messages.wait(self.message_count()))
            .map(|(a, b)| a.max(b));
        if delay == Some(Duration::ZERO) {
            c.bytes.reserve(self.length);
            c.messages.reserve(self.message_count());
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
            c.messages
                .settle(self.message_count(), self.message_count() * used);
        } else {
            return;
        }
        c.wake();
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use Direction::Upload;

    #[test]
    fn control_queues_follow_the_task_while_body_limits_remain_shared() {
        let base = Bandwidth::new();
        let a = base.for_task(crate::TaskId(1, 1));
        let again = base.for_task(crate::TaskId(1, 1));
        let b = base.for_task(crate::TaskId(1, 2));
        assert!(Arc::ptr_eq(&a.control, &again.control));
        assert!(!Arc::ptr_eq(&a.control, &b.control));
        assert!(Arc::ptr_eq(&a.body, &b.body));
    }

    #[tokio::test(start_paused = true)]
    async fn queued_control_frame_adapts_to_smaller_cap_and_cancellation() {
        let bw = Bandwidth::new();
        let mut budget = ControlBudget {
            bytes_per_second: 8.try_into().unwrap(),
            burst_bytes: 8.try_into().unwrap(),
            messages_per_second: 1.try_into().unwrap(),
            burst_messages: 1.try_into().unwrap(),
            max_message: 8.try_into().unwrap(),
            max_waiters: 1.try_into().unwrap(),
        };
        bw.set_control(Upload, budget).unwrap();
        let mut frame = bw.control_frame(Upload, 15);
        assert_eq!(frame.next().await.unwrap(), Some(0..8));
        let start = Instant::now();
        {
            let next = frame.next();
            tokio::pin!(next);
            tokio::select! {
                biased;
                _ = &mut next => panic!("首段已耗尽字节额度"),
                _ = std::future::ready(()) => {}
            }
            assert_eq!(bw.control_usage(Upload).waiting, 1);
            budget.max_message = 4.try_into().unwrap();
            budget.burst_bytes = budget.max_message;
            bw.set_control(Upload, budget).unwrap();
            assert_eq!(next.await.unwrap(), Some(8..12));
        }
        tokio::select! {
            biased;
            _ = frame.next() => panic!("尾段也必须排队"),
            _ = std::future::ready(()) => {}
        }
        assert_eq!(bw.control_usage(Upload).waiting, 0);
        assert_eq!(frame.next().await.unwrap(), Some(12..15));
        assert_eq!(frame.next().await.unwrap(), None);
        // 两段共竞争七个字节，原消息令牌尚未补足，不能为尾段再扣消息。
        assert!((Duration::from_millis(875)..Duration::from_secs(1)).contains(&start.elapsed()));
        let usage = bw.control_usage(Upload);
        assert_eq!(
            (usage.bytes.transferred, usage.messages.transferred),
            (15, 1)
        );
        assert_eq!(
            (usage.bytes.held, usage.messages.held, usage.waiting),
            (0, 0, 0)
        );
    }
}
