//! 先为请求保留回包空间，正文就绪后再竞争字节许可。等待网络和磁盘期间不扣速率。
mod pool;

use crate::{Direction, Error, TaskId, controller::Lease};
pub(crate) use pool::Pool;
use std::{io, ops::Range};
use tokio::time::{Instant, timeout_at};

/// 由存储层分配。相同物理磁盘上的目录必须使用同一个编号。
#[derive(Clone, Copy, Debug, Eq, PartialEq, Hash)]
pub struct DiskId(pub u64);

/// 两个方向共同遵守的资源上限。磁盘分别计量，低水位必须小于高水位。
#[derive(Clone, Copy, Debug)]
pub struct WindowConfig {
    pub requests: usize,
    pub task_requests: usize,
    pub bytes: usize,
    pub disk_jobs: usize,
    pub disk_high: usize,
    pub disk_low: usize,
}

/// 在途请求用完后可归还请求名额，缓冲和磁盘作业仍计入直到使用者退出。
#[derive(Clone, Copy, Debug, Default, Eq, PartialEq, serde::Serialize)]
pub struct WindowUsage {
    pub requests: usize,
    pub bytes: usize,
    pub waiting: usize,
}

/// 每块磁盘的未释放作业与内存。达到高水位后，下降至低水位才开放新作业。
#[derive(Clone, Copy, Debug, Default, Eq, PartialEq)]
pub struct DiskUsage {
    pub jobs: usize,
    pub bytes: usize,
    pub throttled: bool,
}

#[derive(Clone)]
struct Demand {
    task: TaskId,
    disk: DiskId,
    download: bool,
    range: Range<u64>,
    bytes: usize,
}

impl Lease {
    fn demand(&self, disk: DiskId, range: Range<u64>, deadline: Instant) -> Result<Demand, Error> {
        self.check_start(deadline)?;
        let (task, direction) = self.run.validate_range(&range)?;
        let bytes = usize::try_from(range.end - range.start).map_err(|_| Error::InvalidInput)?;
        Ok(Demand {
            task,
            disk,
            download: direction == Direction::Download,
            range,
            bytes,
        })
    }

    fn check_start(&self, deadline: Instant) -> Result<(), Error> {
        if self.is_cancelled() {
            return Err(Error::Stale);
        }
        if Instant::now() >= deadline {
            return Err(Error::TimedOut);
        }
        if self.is_blocked() {
            return Err(Error::Blocked);
        }
        Ok(())
    }

    /// 一次申请整个半开区间的请求名额、磁盘作业和内存。资源不足返回 Busy，未做部分预扣。
    pub fn try_reserve(
        &self,
        disk: DiskId,
        range: Range<u64>,
        deadline: Instant,
    ) -> Result<RequestLease, Error> {
        let demand = self.demand(disk, range, deadline)?;
        self.pool.try_claim(&demand)?;
        RequestLease::new(self, demand, deadline)
    }

    /// 等到本次申请可以完整满足，或等待取消、超时。队列满返回 Busy。
    /// 同一任务的下载区间互斥到写盘收尾，重叠申请返回 Conflict。
    pub async fn reserve(
        &self,
        disk: DiskId,
        range: Range<u64>,
        deadline: Instant,
    ) -> Result<RequestLease, Error> {
        let demand = self.demand(disk, range, deadline)?;
        timeout_at(deadline, self.pool.claim(self, &demand))
            .await
            .map_err(|_| Error::TimedOut)??;
        RequestLease::new(self, demand, deadline)
    }
}

/// 一次在途请求和它对应的缓冲。不能复制。负责写盘的作业必须持有它直到最后一次访问结束。
/// 取消或超时后先停止该请求的回包，再释放该对象。释放前不会把区间移交给下一次申请。
#[must_use]
pub struct RequestLease {
    lease: Lease,
    demand: Demand,
    offset: u64,
    deadline: Instant,
}

impl RequestLease {
    /// 所有者确认本次传输取得进展后，可以延长后续读写时限。取消信号仍然优先。
    pub(crate) fn extend_until(&mut self, deadline: Instant) {
        self.deadline = self.deadline.max(deadline);
    }

    pub(crate) fn owner(&self) -> &Lease {
        &self.lease
    }
    pub(crate) fn interval(&self) -> Range<u64> {
        self.demand.range.clone()
    }
    fn new(lease: &Lease, demand: Demand, deadline: Instant) -> Result<Self, Error> {
        let window = Self {
            lease: lease.clone(),
            offset: demand.range.start,
            demand,
            deadline,
        };
        // 可能在等待水位的过程中收到暂停、删除或显式禁用。失败时由 Drop 一次回滚全部资源。
        window.check_start()?;
        Ok(window)
    }

    /// 在发送新请求或发起预读前复核。传输中的短时桶空由 transfer 异步等待。
    pub fn check_start(&self) -> Result<(), Error> {
        self.lease.check_start(self.deadline)
    }

    /// 等待本轮工作被撤销，用于中断网络和存储等待。
    pub async fn cancelled(&self) {
        self.lease.cancelled().await;
    }

    /// 尚未传输的半开区间，允许按流式 I/O 小步消费。
    pub fn remaining(&self) -> Range<u64> {
        self.offset..self.demand.range.end
    }

    /// 仅在正文就绪时调用。闭包进行一次非阻塞 I/O，并遵守传入的最大长度。
    /// 收发完毕归还请求名额，保留缓冲与区间直到该对象释放。
    pub async fn transfer(
        &mut self,
        max: usize,
        try_io: impl FnOnce(usize) -> io::Result<usize>,
    ) -> io::Result<usize> {
        if !self.demand.download && self.lease.run.managed.is_some() {
            return Err(io::ErrorKind::PermissionDenied.into());
        }
        self.transfer_ready(max, try_io).await
    }

    /// 收齐后归还在途请求名额，正文缓冲和文件区间由窗口继续持有。
    fn advance(&mut self, n: usize) {
        self.offset += n as u64;
        if n != 0 && self.offset == self.demand.range.end {
            // 一个 BT 下载窗口对应一个 Block。完整收到时计速，写盘排队和重试不重复计数。
            if self.demand.download
                && self.lease.run.protocol() == crate::Protocol::Bt
                && let Some(disk) = &self.lease.run.managed
            {
                disk.bt_block_received(self.demand.bytes as u64);
            }
            self.lease.pool.received(self.demand.task);
        }
    }

    /// BT 已匹配到正文帧，连接层单独限制远端读取等待。令牌等待仅由任务撤销中断。
    pub(crate) async fn bt_transfer(
        &mut self,
        max: usize,
        read: impl FnOnce(usize) -> io::Result<usize>,
    ) -> io::Result<usize> {
        if !self.demand.download || self.lease.run.protocol() != crate::Protocol::Bt {
            return Err(io::ErrorKind::PermissionDenied.into());
        }
        let remaining = (self.demand.range.end - self.offset) as usize;
        let n = self
            .lease
            .run
            .transfer(self.offset, max.min(remaining), read)
            .await?;
        self.advance(n);
        Ok(n)
    }

    pub(crate) async fn transfer_ready(
        &mut self,
        max: usize,
        try_io: impl FnOnce(usize) -> io::Result<usize>,
    ) -> io::Result<usize> {
        let remaining = (self.demand.range.end - self.offset) as usize;
        let n = self.meter(max.min(remaining), try_io).await?;
        self.advance(n);
        Ok(n)
    }

    // 压缩帧按线上字节竞争令牌。只有解码器确认完整收尾后才推进原始文件区间。
    pub(crate) async fn packed_read(
        &self,
        max: usize,
        read: impl FnOnce(usize) -> io::Result<usize>,
    ) -> io::Result<usize> {
        if !self.demand.download
            || self.lease.run.protocol() != crate::Protocol::Ed2k
            || self.offset != self.demand.range.start
        {
            return Err(io::ErrorKind::InvalidInput.into());
        }
        self.meter(max, read).await
    }

    pub(crate) fn finish_packed(&mut self, decoded: usize) -> Result<(), Error> {
        if !self.demand.download
            || self.lease.run.protocol() != crate::Protocol::Ed2k
            || self.offset != self.demand.range.start
            || decoded != self.demand.bytes
        {
            return Err(Error::InvalidInput);
        }
        self.offset = self.demand.range.end;
        self.lease.pool.received(self.demand.task);
        Ok(())
    }

    async fn meter(
        &self,
        max: usize,
        try_io: impl FnOnce(usize) -> io::Result<usize>,
    ) -> io::Result<usize> {
        if Instant::now() >= self.deadline {
            return Err(io::ErrorKind::TimedOut.into());
        }
        timeout_at(
            self.deadline,
            self.lease.run.transfer(self.offset, max, |grant| {
                if Instant::now() >= self.deadline {
                    return Err(io::ErrorKind::TimedOut.into());
                }
                try_io(grant)
            }),
        )
        .await
        .map_err(|_| io::ErrorKind::TimedOut)?
    }
}

impl Drop for RequestLease {
    fn drop(&mut self) {
        self.lease
            .pool
            .release(&self.demand, self.offset < self.demand.range.end);
    }
}
