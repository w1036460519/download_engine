//! 磁盘作业持有原运行凭证及窗口。调用方取消 future 时，已启动的阻塞作业仍参与收尾。
use super::{EngineHandle, Lease, Message};
use crate::{
    Error, TaskId,
    storage::{Managed, Unit},
    transfer::RequestLease,
};
use std::io;

enum DiskJob {
    WriteChunk,
    DownloadMaintenance,
    UploadRead,
}

impl EngineHandle {
    async fn disk_job<T: Send + 'static>(
        &self,
        lease: &Lease,
        kind: DiskJob,
        job: impl FnOnce(&Managed) -> Result<T, Error> + Send + 'static,
    ) -> Result<T, Error> {
        if !lease.belongs_to(&self.pool) || lease.is_cancelled() {
            return Err(Error::Stale);
        }
        let download = !matches!(kind, DiskJob::UploadRead);
        if lease.run.downloading() != download {
            return Err(Error::InvalidInput);
        }
        let disk = lease.run.managed.clone().ok_or(Error::Unsupported)?;
        // 普通写入已有任务的独占写许可。校验、同步及上传读取沿用执行池。
        let permit = if matches!(kind, DiskJob::WriteChunk) && self.pool.task_scoped() {
            None
        } else {
            let slots = self.sync.as_ref().ok_or(Error::Unsupported)?.0.clone();
            Some(tokio::select! {
                permit = slots.acquire_owned() => permit.map_err(|_| Error::Closed)?,
                _ = lease.cancelled() => return Err(Error::Stale),
            })
        };
        let guard = lease.clone();
        let result = tokio::task::spawn_blocking(move || {
            let _permit = permit;
            let written = guard.run.downloading().then(|| disk.written());
            let result = if guard.is_cancelled() {
                Err(Error::Stale)
            } else {
                crate::storage::with_task(guard.run.task_id(), || job(&disk))
            };
            // 在实际写盘线程发出通知。外层等待超时也不会漏掉已写入的进度。
            if written.is_some_and(|before| before != disk.written()) {
                guard.run.events.publish();
            }
            result
        })
        .await
        .map_err(|_| Error::Storage)?;
        if lease.is_cancelled() && result.is_ok() {
            return Err(Error::Stale);
        }
        result
    }

    pub(crate) async fn prepare_http(
        &self,
        lease: &Lease,
        restart: bool,
        length: Option<u64>,
        layout: Option<crate::http::HttpLayout>,
    ) -> Result<(), Error> {
        // 替换表示前等旧作业放开写锁，再撤销断点，最后允许截断。
        let mut writers = lease.writers().await?;
        self.call(|tx| Message::HttpBody(lease.clone(), restart, length, tx))
            .await?;
        self.disk_job(lease, DiskJob::DownloadMaintenance, move |disk| {
            disk.prepare_stream(layout, restart, &mut writers)
        })
        .await
    }

    /// 刷盘和游标更新在同一阻塞作业内完成。等待数据库时已释放写锁。
    pub(crate) async fn sync_http_piece(
        &self,
        lease: &Lease,
        index: usize,
        finished: bool,
    ) -> Result<(), Error> {
        let mut writers = lease.writers().await?;
        let changed = self
            .disk_job(lease, DiskJob::DownloadMaintenance, move |disk| {
                disk.sync_http_piece(index, finished, &mut writers)
            })
            .await?;
        if changed {
            self.call(|tx| Message::HttpCheckpoint(lease.clone(), tx))
                .await?;
        }
        Ok(())
    }

    /// 暂停、超时或传输异常会丢弃网络 future，已经启动的磁盘写入仍会持锁到完成。
    pub(crate) async fn drain_http(&self, lease: &Lease) -> Result<(), Error> {
        let mut writers = lease.draining_writers().await?;
        let disk = lease.run.managed.clone().ok_or(Error::Unsupported)?;
        let Some(layout) = disk.http_layout()? else {
            return Ok(());
        };
        let guard = lease.clone();
        let slots = self.sync.as_ref().ok_or(Error::Unsupported)?.0.clone();
        let permit = slots.acquire_owned().await.map_err(|_| Error::Closed)?;
        tokio::task::spawn_blocking(move || {
            let _permit = permit;
            crate::storage::with_task(guard.run.task_id(), || {
                for index in 0..layout.pieces.len() {
                    disk.sync_http_piece(index, false, &mut writers)?;
                }
                Ok::<_, Error>(())
            })
        })
        .await
        .map_err(|_| Error::Storage)??;
        self.call(|tx| Message::HttpCheckpoint(lease.clone(), tx))
            .await
    }

    /// 将一个已收齐的下载窗口按逻辑偏移写入文件清单。接管缓冲与窗口，写完后自动释放。
    /// 禁止写入填充区、已封存的校验单元或跳过未知长度流的前缀。
    pub async fn write(&self, window: RequestLease, data: Vec<u8>) -> Result<(), Error> {
        let bytes = data.len();
        let range = window.interval();
        if !window.remaining().is_empty() || bytes as u64 != range.end - range.start {
            return Err(Error::InvalidInput);
        }
        self.write_chunk(window, data, bytes, ()).await.map(drop)
    }

    /// 用已计费的接收位置反推本次写入范围。写完后归还窗口和缓冲，供下一次读取复用。
    /// 写盘期间持有片的领取凭证，连接被取消时也要等写完才能交给其他来源。
    pub(crate) async fn write_chunk<T: Send + 'static>(
        &self,
        window: RequestLease,
        data: Vec<u8>,
        bytes: usize,
        hold: T,
    ) -> Result<(RequestLease, Vec<u8>), Error> {
        let owner = window.owner().clone();
        let end = window.remaining().start;
        let start = end.checked_sub(bytes as u64).ok_or(Error::InvalidInput)?;
        if start < window.interval().start || bytes == 0 || bytes > data.len() {
            return Err(Error::InvalidInput);
        }
        // 收到有效正文后才取唯一写许可。将它移到阻塞作业，成功或失败都在实际写完时归还。
        // 即使 Peer 中途取消等待，也不能让下一次写入提前开始。
        let mut writers = owner.writers().await?;
        self.disk_job(&owner, DiskJob::WriteChunk, move |disk| {
            let _hold = hold;
            disk.write(start..end, &data[..bytes], &mut writers)?;
            Ok((window, data))
        })
        .await
    }

    /// BT 每次交付完整的请求区间。可恢复错误重试时复用同一窗口和正文。
    pub(crate) async fn write_bt_block<T: Send + 'static>(
        &self,
        lease: &Lease,
        block: std::sync::Arc<(RequestLease, Vec<u8>)>,
        hold: T,
    ) -> Result<(), Error> {
        let range = block.0.interval();
        if !block.0.remaining().is_empty() || range.end - range.start != block.1.len() as u64 {
            return Err(Error::InvalidInput);
        }
        let mut writers = lease.writers().await?;
        self.disk_job(lease, DiskJob::WriteChunk, move |disk| {
            let _hold = hold;
            crate::storage::bt_save(|| disk.write(range, &block.1, &mut writers))
        })
        .await
    }
    pub(crate) async fn sealed_unit(
        &self,
        lease: &Lease,
        start: u64,
    ) -> Result<Option<Unit>, Error> {
        self.disk_job(lease, DiskJob::DownloadMaintenance, move |disk| {
            disk.sealed_unit(start)
        })
        .await
    }

    /// 从磁盘复核完整单元。成功后提交断点，按文件选择和整片授权更新进度及分享范围。
    pub async fn verify_unit(&self, lease: &Lease, unit: Unit) -> Result<(), Error> {
        self.verify_holding(lease, unit, ()).await
    }

    /// 校验会补写跨文件片。即使 Peer 此时断开，后台作业结束前也不能重复领取。
    pub(crate) async fn verify_holding<T: Send + 'static>(
        &self,
        lease: &Lease,
        unit: Unit,
        hold: T,
    ) -> Result<(), Error> {
        let protocol = lease.run.protocol();
        let proof = unit.clone();
        let mut writers = lease.writers().await?;
        self.disk_job(lease, DiskJob::DownloadMaintenance, move |disk| {
            let _hold = hold;
            let mut verify = || disk.verify(protocol, &proof, Some(&mut writers));
            if protocol == crate::Protocol::Bt {
                crate::storage::bt_save(verify)
            } else {
                verify()
            }
        })
        .await?;
        self.call(|tx| Message::Unit(lease.clone(), Box::new(unit), tx))
            .await
    }

    /// 查询管理文件中已持久化的完整单元，偏移使用协议逻辑坐标。
    pub async fn units(&self, id: TaskId) -> Result<Vec<Unit>, Error> {
        self.restored_units(id).await?.collect()
    }

    pub(crate) async fn restored_units(
        &self,
        id: TaskId,
    ) -> Result<crate::storage::RestoredUnits, Error> {
        self.call(|tx| Message::Units(id, tx)).await
    }

    pub(super) async fn finish_layout(&self, lease: &Lease) -> Result<(), Error> {
        let mut writers = lease.writers().await?;
        let end = self
            .disk_job(lease, DiskJob::DownloadMaintenance, move |disk| {
                disk.finish(&mut writers)
            })
            .await?;
        self.call(|tx| Message::End(lease.clone(), end, tx)).await
    }

    /// 接管上传窗口，按授权范围预读。返回对象持有读盘和内存许可，发送或取消后须释放。
    pub async fn read_upload(&self, window: RequestLease) -> Result<UploadBuffer, Error> {
        window.check_start()?;
        let lease = window.owner().clone();
        let (window, data) = self
            .disk_job(&lease, DiskJob::UploadRead, move |disk| {
                window.check_start()?;
                let data = disk.read(window.remaining())?;
                Ok((window, data))
            })
            .await?;
        Ok(UploadBuffer {
            window,
            data,
            cursor: 0,
        })
    }
}

/// 一个已预读且未撤权的上传请求。缓冲区仅在带宽许可有效的非阻塞写回调内可见。
#[must_use]
pub struct UploadBuffer {
    window: RequestLease,
    data: Vec<u8>,
    cursor: usize,
}

impl UploadBuffer {
    // BEP 52 的证明属于控制消息。只把已授权的预读内容送入叶块摘要，不暴露原文或累计分享流量。
    pub(crate) fn hash_bt(
        self,
        leaves: &mut crate::integrity::merkle::Leaves,
    ) -> Result<(), Error> {
        self.window.check_start()?;
        if self.window.owner().run.protocol() != crate::Protocol::Bt || self.cursor != 0 {
            return Err(Error::InvalidInput);
        }
        leaves.update(&self.data);
        Ok(())
    }

    // 额外窗口只在压缩工作期间持有。资源紧张或没有压缩收益时，直接使用已有正文。
    pub(crate) async fn compress_ed2k(
        self,
        disk: crate::transfer::DiskId,
        deadline: tokio::time::Instant,
    ) -> Result<(Self, bool), Error> {
        use zlib_rs::{Deflate, DeflateFlush, Status};
        if self.window.owner().run.protocol() != crate::Protocol::Ed2k || self.cursor != 0 {
            return Err(Error::InvalidInput);
        }
        let scratch = match self
            .window
            .owner()
            .try_reserve(disk, self.window.interval(), deadline)
        {
            Ok(window) => window,
            Err(Error::Busy) => return Ok((self, false)),
            Err(e) => return Err(e),
        };
        tokio::task::spawn_blocking(move || {
            let _scratch = scratch;
            self.window.check_start()?;
            let mut buf = self;
            let mut packed = vec![0; buf.data.len()];
            let mut z = Deflate::new(1, true, 15);
            let status = z
                .compress(&buf.data, &mut packed, DeflateFlush::Finish)
                .map_err(|_| Error::Storage)?;
            let ok = status == Status::StreamEnd
                && z.total_in() == buf.data.len() as u64
                && z.total_out() < z.total_in();
            if ok {
                packed.truncate(z.total_out() as usize);
                buf.data = packed;
            }
            Ok((buf, ok))
        })
        .await
        .map_err(|_| Error::Storage)?
    }

    /// 剩余待发的正文长度。
    pub fn remaining(&self) -> usize {
        self.data.len() - self.cursor
    }

    /// 等待该次上传撤销，随后应丢弃未发送的缓存并释放此对象。
    pub async fn cancelled(&self) {
        self.window.cancelled().await;
    }

    /// 连接可写时发送预读的正文。获取带宽许可后仍需检查分享授权，无需再次访问磁盘。
    pub async fn send(
        &mut self,
        try_write: impl FnOnce(&[u8]) -> io::Result<usize>,
    ) -> io::Result<usize> {
        let start = self.cursor;
        let sent = self
            .window
            .transfer_ready(self.remaining(), |n| {
                try_write(&self.data[start..start + n])
            })
            .await?;
        self.cursor += sent;
        Ok(sent)
    }
}
