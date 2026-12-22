//! 本轮传输许可。按运行代次、方向和区间检查工作，正文按实际收发结算。
use super::*;
use crate::{
    PeerId,
    bandwidth::{Flow, TransferReport},
};
use std::io;

// 多个 Peer 同时申请最后一段分享额度时，只有拿到余量的一方能提交数据。
// 在实际发送前才预留。网络写入结束、短写或异常退出都立即结清。
struct UploadCredit<'a> {
    run: &'a Run,
    permitted: usize,
    used: usize,
}

impl Drop for UploadCredit<'_> {
    fn drop(&mut self) {
        let reached = {
            let mut p = self.run.progress.lock().unwrap();
            p.reserved -= self.permitted as u128;
            p.uploaded = p.uploaded.saturating_add(self.used as u128);
            p.upload_dirty |= self.used != 0;
            let reached = p.reached();
            if reached {
                p.service(false);
            }
            reached
        };
        if self.used != 0 {
            self.run.events.publish();
        }
        if reached {
            self.run.token.cancel();
            // 倍率由最后一次实际写入触发，没有对应的管理命令。立即通知等待重询的来源。
            if let Some(channel) = &self.run.channel {
                channel.wake_discovery();
            }
            if let Some(changed) = &self.run.changed {
                changed.notify_one();
            }
        }
    }
}

/// 只允许本轮运行在获准区间内提交一次非阻塞 I/O。驱动收到取消后释放句柄。
#[derive(Clone)]
pub struct Run {
    pub(crate) events: TaskEvents,
    channel: Option<crate::network::ChannelLease>,
    pub(crate) changed: Option<Arc<tokio::sync::Notify>>,
    pub(crate) managed: Option<Arc<crate::storage::Managed>>,
    flow: Flow,
    peer: Option<PeerId>,
    token: Arc<CancellationToken>,
    bandwidth: Bandwidth,
    range: Range<u64>,
    progress: Arc<Mutex<Progress>>,
}

impl Run {
    pub(crate) fn downloading(&self) -> bool {
        self.flow.2 == Direction::Download
    }
    pub(crate) fn protocol(&self) -> Protocol {
        self.flow.1
    }
    pub(crate) fn task_id(&self) -> TaskId {
        self.flow.0
    }
    pub(crate) fn validate_range(&self, range: &Range<u64>) -> Result<(TaskId, Direction), Error> {
        if range.is_empty() || range.start < self.range.start || range.end > self.range.end {
            return Err(Error::InvalidInput);
        }
        Ok((self.flow.0, self.flow.2))
    }

    /// 绑定来源，之后所有正文传输都同时受该来源的上限约束。
    pub fn with_peer(mut self, peer: PeerId) -> Self {
        if self.channel.is_none() {
            self.peer = Some(peer);
        }
        self
    }

    pub(crate) fn bind_channel(
        &mut self,
        channel: crate::network::ChannelLease,
        peer: Option<PeerId>,
    ) -> Result<(), Error> {
        if self.channel.is_some() || self.peer.is_some() && self.peer != peer {
            return Err(Error::Conflict);
        }
        self.channel = Some(channel);
        self.peer = peer;
        Ok(())
    }

    /// 显式禁用正文时不可发起新块请求或预读。短时令牌不足不阻塞请求窗口。
    pub fn is_blocked(&self) -> bool {
        self.bandwidth.blocked(self.flow, self.peer)
    }

    // 已获授权的 BT 片可能以虚拟零结尾。零字节占线路带宽，但不能增加有效分享倍率。
    pub(crate) async fn send_bt_padding(
        &self,
        max: usize,
        write: impl FnOnce(&[u8]) -> io::Result<usize>,
    ) -> io::Result<usize> {
        static ZERO: [u8; 16 * 1024] = [0; 16 * 1024];
        if self.flow.1 != Protocol::Bt || self.flow.2 != Direction::Upload || self.channel.is_none()
        {
            return Err(io::ErrorKind::PermissionDenied.into());
        }
        self.bandwidth
            .transfer(
                self.flow,
                self.peer,
                &self.token,
                max.min(ZERO.len()),
                std::future::ready(Ok(())),
                |n| {
                    if self.is_cancelled() || self.progress.lock().unwrap().reached() {
                        return Err(io::ErrorKind::Interrupted.into());
                    }
                    Ok(TransferReport {
                        permitted: n,
                        reported: write(&ZERO[..n])?,
                    })
                },
            )
            .await
    }

    pub fn is_cancelled(&self) -> bool {
        self.token.is_cancelled() || self.channel.as_ref().is_some_and(|c| c.is_cancelled())
    }
    pub async fn cancelled(&self) {
        if let Some(channel) = &self.channel {
            tokio::select! {_=channel.cancelled()=>{},_=self.token.cancelled()=>{}}
        } else {
            self.token.cancelled().await
        }
    }

    /// 适用于原始正文。压缩传输需要在协议层区分线上字节和有效正文。
    pub async fn transfer(
        &self,
        offset: u64,
        max: usize,
        try_io: impl FnOnce(usize) -> io::Result<usize>,
    ) -> io::Result<usize> {
        self.transfer_checked(offset, max, std::future::ready(Ok(())), try_io)
            .await
    }

    pub(crate) async fn transfer_checked(
        &self,
        offset: u64,
        max: usize,
        before_io: impl Future<Output = io::Result<()>>,
        try_io: impl FnOnce(usize) -> io::Result<usize>,
    ) -> io::Result<usize> {
        if max == 0 || !self.range.contains(&offset) {
            return Err(io::ErrorKind::InvalidInput.into());
        }
        let bound = usize::try_from(self.range.end - offset).unwrap_or(usize::MAX);
        let transfer = self.bandwidth.transfer(
            self.flow,
            self.peer,
            &self.token,
            max.min(bound),
            before_io,
            |grant| {
                if self.is_cancelled() {
                    return Err(io::ErrorKind::Interrupted.into());
                }
                if self.flow.2 == Direction::Download {
                    return Ok(TransferReport {
                        permitted: grant,
                        reported: try_io(grant)?,
                    });
                }
                let permitted = {
                    let mut p = self.progress.lock().unwrap();
                    if p.reached() {
                        return Err(io::ErrorKind::Interrupted.into());
                    }
                    let limit = p.remaining().map_or(grant, |n| {
                        (grant as u128).min(n.saturating_sub(p.reserved)) as usize
                    });
                    if limit == 0 {
                        return Err(io::ErrorKind::WouldBlock.into());
                    }
                    p.reserved += limit as u128;
                    limit
                };
                let mut credit = UploadCredit {
                    run: self,
                    permitted,
                    used: 0,
                };
                let report = TransferReport {
                    permitted,
                    reported: try_io(permitted)?,
                };
                credit.used = report.charged();
                Ok(report)
            },
        );
        if let Some(channel) = &self.channel {
            tokio::select! {
               biased;
               _=channel.cancelled()=>Err(io::ErrorKind::Interrupted.into()),
               result=transfer=>result,
            }
        } else {
            transfer.await
        }
    }
}

impl Engine {
    pub(super) fn open(&mut self, id: TaskId, upload: Option<Range<u64>>) -> Result<Run, Error> {
        self.check_work(id, upload.as_ref())?;
        let bandwidth = self.bandwidth.clone();
        let events = self.events.clone();
        let task = self.task_mut(id)?;
        let (direction, range, token) = if let Some(range) = upload {
            (Direction::Upload, range, task.up.open()?)
        } else {
            let end = if task.managed.as_ref().is_some_and(|m| m.manifest.stream()) {
                u64::MAX
            } else {
                task.size
            };
            (Direction::Download, 0..end, task.down.open()?)
        };
        Ok(Run {
            events,
            channel: None,
            changed: None,
            managed: task.managed.clone(),
            flow: Flow(id, task.key.protocol, direction),
            peer: None,
            token,
            bandwidth,
            range,
            progress: task.progress.clone(),
        })
    }

    pub(super) fn current_download(&mut self, run: &Run) -> Result<&mut Task, Error> {
        let t = self.tasks.get_mut(&run.flow.0).ok_or(Error::Stale)?;
        if run.is_cancelled()
            || !t
                .down
                .0
                .as_ref()
                .is_some_and(|token| Arc::ptr_eq(token, &run.token))
        {
            return Err(Error::Stale);
        }
        Ok(t)
    }
}
