//! 一个连接有一个有界上传队列。取消尚未发出的请求可立即退还窗口，已经开始的帧不能截断后复用。
use super::{BtError, Config, Result, Swarm, Task, wire::Block};
use crate::network::{ChannelLease, direct::Writer};
use std::{io, ops::Range};
use tokio::{sync::mpsc, time::Instant};
use tokio_util::sync::CancellationToken;

const QUEUE: usize = 64;
pub(super) struct Queue {
    tx: mpsc::Sender<Job>,
    pending: Vec<(Block, CancellationToken)>,
}

pub(super) struct Job {
    block: Block,
    channel: ChannelLease,
    token: CancellationToken,
}
impl Drop for Job {
    fn drop(&mut self) {
        self.token.cancel();
    }
}
impl Queue {
    pub fn new() -> (Self, mpsc::Receiver<Job>) {
        let (tx, rx) = mpsc::channel(QUEUE);
        (
            Self {
                tx,
                pending: Vec::new(),
            },
            rx,
        )
    }
    pub fn push(&mut self, block: Block, channel: &ChannelLease) -> Result<()> {
        self.pending.retain(|(_, token)| !token.is_cancelled());
        if self.pending.iter().any(|(b, _)| *b == block) {
            return Ok(());
        }
        let token = CancellationToken::new();
        self.tx
            .try_send(Job {
                block,
                channel: channel.clone(),
                token: token.clone(),
            })
            .map_err(|_| BtError::Kernel(crate::Error::Busy))?;
        self.pending.push((block, token));
        Ok(())
    }
    pub fn cancel(&mut self, block: Option<Block>) {
        for (b, token) in &self.pending {
            if block.is_none_or(|v| v == *b) {
                token.cancel();
            }
        }
    }
    // 连接按顺序处理上传。队尾退出后，之前的请求也已发完或撤销。
    pub fn last_pending(&self) -> Option<CancellationToken> {
        self.pending
            .iter()
            .rev()
            .find(|(_, token)| !token.is_cancelled())
            .map(|(_, token)| token.clone())
    }
}

fn split(task: &Task, block: Block, swarm: Swarm) -> Result<(Range<u64>, Range<u64>, usize)> {
    let meta = task.torrent();
    let range = block.upload_range(meta, swarm)?;
    let piece = meta.span(block.index)?;
    let last = meta.files.partition_point(|f| f.span.end < piece.end);
    let file = meta.files.get(last).ok_or(BtError::Layout)?;
    let real_end = if file.padding {
        file.span.start
    } else {
        piece.end
    };
    let real = range.start..range.end.min(real_end).max(range.start);
    let zeros = (range.end - real.end) as usize;
    // 填充不独立授权。全零请求仍以同一已验证片内的真实字节申请分享名额。
    let anchor = if real.is_empty() {
        piece.start..piece.start + 1
    } else {
        real.clone()
    };
    Ok((real, anchor, zeros))
}

impl Job {
    async fn send(
        &self,
        task: &Task,
        config: Config,
        swarm: Swarm,
        writer: &Writer,
        deadline: Instant,
        started: &mut bool,
    ) -> Result<()> {
        if !task.shareable(self.block.index) {
            return Err(BtError::Wire);
        }
        let (real, anchor, mut zeros) = split(task, self.block, swarm)?;
        let h = &task.h;
        let lease = self.channel.bind(h.upload_ready(task.id, anchor).await?)?;
        if lease.is_blocked() {
            return Err(crate::Error::Blocked.into());
        }
        let mut start = real.start;
        let header = self.block.header(7);
        let mut frame = writer.frame(&header, &self.token).await?;
        while start < real.end {
            let end = real.end.min(start + h.max_request_bytes() as u64);
            let request = lease.reserve(config.disk, start..end, deadline).await?;
            let mut buffer = h.read_upload(request).await?;
            while buffer.remaining() > 0 {
                frame.writable().await?;
                match buffer.send(|data| frame.try_write(data, started)).await {
                    Ok(_) => {}
                    Err(e) if e.kind() == io::ErrorKind::WouldBlock => {
                        tokio::task::yield_now().await
                    }
                    Err(e) => return Err(e.into()),
                }
            }
            start = end;
        }
        while zeros > 0 {
            frame.writable().await?;
            match lease
                .run
                .send_bt_padding(zeros, |data| frame.try_write(data, started))
                .await
            {
                Ok(n) => zeros -= n,
                Err(e) if e.kind() == io::ErrorKind::WouldBlock => continue,
                Err(e) => return Err(e.into()),
            }
        }
        Ok(())
    }
}

pub(super) async fn serve(
    task: &Task,
    config: Config,
    swarm: Swarm,
    mut rx: mpsc::Receiver<Job>,
    writer: Writer,
    deadline: Instant,
) -> Result<()> {
    while let Some(job) = rx.recv().await {
        let mut started = false;
        let result = tokio::select! {
            biased;
            _ = job.channel.cancelled() => Err(BtError::Cancelled),
            _ = job.token.cancelled() => Err(BtError::Cancelled),
            res = job.send(task, config, swarm, &writer, deadline, &mut started) => res,
        };
        match result {
            Err(
                BtError::Cancelled
                | BtError::Kernel(crate::Error::Blocked | crate::Error::SharingStopped),
            ) if !started => {
                if swarm == Swarm::V2 {
                    writer
                        .control::<BtError>(&job.block.header(16), None)
                        .await?;
                }
                continue;
            }
            other => other?,
        }
    }
    Ok(())
}
