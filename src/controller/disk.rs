//! 磁盘作业持有原运行凭证及窗口。调用方取消 future 时，已启动的阻塞作业仍参与收尾。
use super::{EngineHandle, Lease, Message};
use crate::{
    Error, TaskId,
    storage::{Managed, Unit},
    transfer::RequestLease,
};
use std::{io, sync::Arc};

use tokio::sync::{OwnedSemaphorePermit, Semaphore, mpsc, oneshot};

// 缓存只弱引用控制器。管理端释放最后一个句柄时，仍能通知持有预读数据的上传方退出。
struct DiskAccess {
    slots: Arc<Semaphore>,
    sender: mpsc::WeakSender<Message>,
}

impl DiskAccess {
    async fn execute<T: Send + 'static>(
        &self,
        lease: &Lease,
        permit: OwnedSemaphorePermit,
        job: impl FnOnce(&Managed) -> Result<T, Error> + Send + 'static,
    ) -> Result<T, Error> {
        let disk = lease.run.managed.clone().ok_or(Error::Unsupported)?;
        let sender = self.sender.clone();
        let guard = lease.clone();
        let (result, notice) = tokio::task::spawn_blocking(move || {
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
            let notice = if matches!(result, Err(Error::FileChanged)) {
                disk.revoke();
                // 外层 future 即使因超时被丢弃，文件变化也必须独立通知控制器。
                Some(tokio::spawn(async move {
                    let tx = sender.upgrade().ok_or(Error::Closed)?;
                    let (reply, rx) = oneshot::channel();
                    tx.send(Message::Changed(guard, reply))
                        .await
                        .map_err(|_| Error::Closed)?;
                    rx.await.map_err(|_| Error::Closed)?
                }))
            } else {
                None
            };
            (result, notice)
        })
        .await
        .map_err(|_| Error::Storage)?;
        if let Some(notice) = notice {
            notice.await.map_err(|_| Error::Storage)??;
        }
        if lease.is_cancelled() && result.is_ok() {
            return Err(Error::Stale);
        }
        result
    }

    // 已取得正文令牌，只进行一次版本复核。不占着令牌等待其他磁盘作业。
    async fn before_send(&self, lease: Lease, range: std::ops::Range<u64>) -> io::Result<()> {
        let permit = self
            .slots
            .clone()
            .try_acquire_owned()
            .map_err(|_| io::ErrorKind::WouldBlock)?;
        self.execute(&lease, permit, move |disk| disk.check_send(&range))
            .await
            .map_err(|error| match error {
                Error::Busy => io::ErrorKind::WouldBlock.into(),
                Error::Storage => io::Error::other("文件状态读取失败"),
                _ => io::ErrorKind::Interrupted.into(),
            })
    }
}

impl EngineHandle {
    fn disk_access(&self) -> Result<DiskAccess, Error> {
        Ok(DiskAccess {
            slots: self.sync.as_ref().ok_or(Error::Unsupported)?.0.clone(),
            sender: self.management.sender.downgrade(),
        })
    }

    async fn disk_job<T: Send + 'static>(
        &self,
        lease: &Lease,
        download: bool,
        job: impl FnOnce(&Managed) -> Result<T, Error> + Send + 'static,
    ) -> Result<T, Error> {
        if !lease.belongs_to(&self.pool) || lease.is_cancelled() {
            return Err(Error::Stale);
        }
        if lease.run.downloading() != download {
            return Err(Error::InvalidInput);
        }
        let access = self.disk_access()?;
        let permit = tokio::select! {
            p=access.slots.clone().acquire_owned()=>p.map_err(|_|Error::Closed)?,
            _=lease.cancelled()=>return Err(Error::Stale),
        };
        access.execute(lease, permit, job).await
    }

    pub(crate) async fn prepare_http(
        &self,
        lease: &Lease,
        offset: u64,
        length: Option<u64>,
    ) -> Result<(), Error> {
        self.call(|tx| Message::HttpBody(lease.clone(), offset, length, tx))
            .await?;
        self.disk_job(lease, true, move |disk| disk.prepare_stream(offset))
            .await
    }

    // 未知长度的最后一次读取可能不满窗口。写入仅覆盖已计费的前缀，缓冲仍按原申请量持有。
    pub(crate) async fn write_tail(
        &self,
        window: RequestLease,
        data: Vec<u8>,
    ) -> Result<(), Error> {
        let owner = window.owner().clone();
        let range = window.interval().start..window.remaining().start;
        if data.len() as u64 != range.end - range.start
            || owner.run.protocol() != crate::Protocol::Http
        {
            return Err(Error::InvalidInput);
        }
        self.disk_job(&owner, true, move |disk| {
            let _window = window;
            disk.write(range, &data)
        })
        .await
    }

    /// 将一个已收齐的下载窗口按逻辑偏移写入文件清单。接管缓冲与窗口，写完后自动释放。
    /// 禁止写入填充区、已封存的校验单元或跳过未知长度流的前缀。
    pub async fn write(&self, window: RequestLease, data: Vec<u8>) -> Result<(), Error> {
        let owner = window.owner().clone();
        let range = window.interval();
        if !window.remaining().is_empty() || data.len() as u64 != range.end - range.start {
            return Err(Error::InvalidInput);
        }
        self.disk_job(&owner, true, move |disk| {
            let _window = window;
            disk.write(range, &data)
        })
        .await
    }

    pub(crate) async fn sealed_unit(
        &self,
        lease: &Lease,
        start: u64,
    ) -> Result<Option<Unit>, Error> {
        self.disk_job(lease, true, move |disk| disk.sealed_unit(start))
            .await
    }

    /// 从磁盘复核完整单元。成功后提交断点，按文件选择和整片授权更新进度及分享范围。
    pub async fn verify_unit(&self, lease: &Lease, unit: Unit) -> Result<(), Error> {
        let protocol = lease.run.protocol();
        let proof = unit.clone();
        self.disk_job(lease, true, move |disk| {
            disk.verify(protocol, &proof, false)
        })
        .await?;
        self.call(|tx| Message::Unit(lease.clone(), Box::new(unit), tx))
            .await
    }

    /// 查询管理文件中已持久化的完整单元，偏移使用协议逻辑坐标。
    pub async fn units(&self, id: TaskId) -> Result<Vec<Unit>, Error> {
        self.call(|tx| Message::Units(id, tx)).await
    }

    pub(super) async fn finish_layout(&self, lease: &Lease) -> Result<(), Error> {
        let end = self.disk_job(lease, true, |disk| disk.finish(None)).await?;
        self.call(|tx| Message::End(lease.clone(), end, tx)).await
    }

    /// 接管上传窗口，按授权范围预读。返回对象持有读盘和内存许可，发送或取消后须释放。
    pub async fn read_upload(&self, window: RequestLease) -> Result<UploadBuffer, Error> {
        window.check_start()?;
        let lease = window.owner().clone();
        let disk = lease.run.managed.clone().ok_or(Error::Unsupported)?;
        let (window, data) = self
            .disk_job(&lease, false, move |disk| {
                window.check_start()?;
                let data = disk.read(window.remaining())?;
                Ok((window, data))
            })
            .await?;
        Ok(UploadBuffer {
            access: self.disk_access()?,
            window,
            disk,
            data,
            cursor: 0,
        })
    }
}

/// 一个已预读且未撤权的上传请求。缓冲区仅在带宽许可有效的非阻塞写回调内可见。
#[must_use]
pub struct UploadBuffer {
    access: DiskAccess,
    window: RequestLease,
    disk: Arc<Managed>,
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

    /// 连接可写时调用一次。闭包只能写入所给前缀。文件变化或分享撤销时不再传入数据。
    pub async fn send(
        &mut self,
        try_write: impl FnOnce(&[u8]) -> io::Result<usize>,
    ) -> io::Result<usize> {
        let start = self.cursor;
        let range = self.window.remaining();
        let check = self.access.before_send(self.window.owner().clone(), range);
        let sent = self
            .window
            .transfer_ready(self.remaining(), check, |n| {
                if self.disk.revoked() {
                    return Err(io::ErrorKind::Interrupted.into());
                }
                try_write(&self.data[start..start + n])
            })
            .await?;
        self.cursor += sent;
        Ok(sent)
    }
}
