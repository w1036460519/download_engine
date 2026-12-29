//! 一个连接有一个有界上传队列。取消尚未发出的请求可立即退还窗口，已经开始的帧不能截断后复用。
use super::{
    BtError, Config, Result, Task,
    session::{Gate, Progress},
    wire::Block,
};
use crate::network::{ChannelLease, direct::Writer};
use std::{
    io,
    ops::Range,
    sync::atomic::{AtomicBool, Ordering::Relaxed},
};
use tokio::{sync::mpsc, time::Instant};
use tokio_util::sync::CancellationToken;

const QUEUE: usize = 64;
pub(super) struct Queue {
    tx: mpsc::Sender<Job>,
    pending: Vec<(Block, CancellationToken)>,
}

/// 帧写出任一字节后，取消只能关闭连接。正文短写也应刷新有效进展。
struct Sending<'a> {
    started: AtomicBool,
    progress: &'a Progress,
}

pub(super) struct Job {
    gate: Gate,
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
    pub fn push(
        &mut self,
        block: Block,
        channel: &ChannelLease,
        gate: Gate,
        fast: bool,
    ) -> Result<bool> {
        self.pending.retain(|(_, token)| !token.is_cancelled());
        if self.pending.iter().any(|(b, _)| *b == block) {
            return Ok(false);
        }
        let token = CancellationToken::new();
        match self.tx.try_send(Job {
            gate,
            block,
            channel: channel.clone(),
            token: token.clone(),
        }) {
            Ok(()) => {}
            Err(mpsc::error::TrySendError::Full(_)) if fast => return Ok(false),
            Err(mpsc::error::TrySendError::Full(_)) => {
                return Err(BtError::Kernel(crate::Error::Busy));
            }
            Err(_) => return Err(BtError::Cancelled),
        }
        self.pending.push((block, token));
        Ok(true)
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

fn split(task: &Task, block: Block) -> Result<(Range<u64>, Range<u64>, usize)> {
    let meta = task.torrent();
    let range = block.range(meta)?;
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

impl Sending<'_> {
    fn write(&self, send: impl FnOnce(&mut bool) -> io::Result<usize>) -> io::Result<usize> {
        let mut started = false;
        let result = send(&mut started);
        if started {
            self.started.store(true, Relaxed);
        }
        result
    }
}
impl Job {
    async fn send(
        &self,
        task: &Task,
        config: Config,

        writer: &Writer,
        deadline: Instant,
        state: &Sending<'_>,
    ) -> Result<()> {
        if !task.shareable(self.block.index) {
            return Err(BtError::Wire);
        }
        let (real, anchor, mut zeros) = split(task, self.block)?;
        let h = &task.h;
        let lease = {
            let _waiting = state.progress.local_wait();
            self.channel.bind(h.upload_ready(task.id, anchor).await?)?
        };
        if lease.is_blocked() {
            return Err(crate::Error::Blocked.into());
        }
        let mut start = real.start;
        let header = self.block.header(7);
        let mut frame = writer.frame(&header, &self.token).await?;
        while start < real.end {
            let end = real.end.min(start + h.max_request_bytes() as u64);
            let mut buffer = {
                let _waiting = state.progress.local_wait();
                let request = lease.reserve(config.disk, start..end, deadline).await?;
                h.read_upload(request).await?
            };
            while buffer.remaining() > 0 {
                frame.writable().await?;
                let _tokens = state.progress.local_wait();
                match buffer
                    .send(|data| state.write(|started| frame.try_write(data, started)))
                    .await
                {
                    Ok(0) => {}
                    Ok(_) => state.progress.record(),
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
            let _tokens = state.progress.local_wait();
            match lease
                .run
                .send_bt_padding(zeros, |data| {
                    state.write(|started| frame.try_write(data, started))
                })
                .await
            {
                Ok(0) => {}
                Ok(n) => {
                    zeros -= n;
                    state.progress.record();
                }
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

    mut rx: mpsc::Receiver<Job>,
    writer: Writer,
    clock: &super::session::Clock,
    progress: &Progress,
    fast: bool,
) -> Result<()> {
    while let Some(job) = rx.recv().await {
        let deadline = clock.deadline(config.idle_timeout);
        // 暂停可能先于读循环到达，也可能在排队期间已暂停再恢复。
        if job.gate.changed() || job.gate.paused() {
            if fast {
                writer
                    .control::<BtError>(&job.block.header(16), None)
                    .await?;
            }
            continue;
        }
        let mut gate = job.gate.clone();
        let state = Sending {
            started: AtomicBool::new(false),
            progress,
        };
        let result = tokio::select! {
            biased;
            _ = gate.next() => Err(BtError::Cancelled),
            _ = job.channel.cancelled() => Err(BtError::Cancelled),
            res = async {
                let send=job.send(task,config,&writer,deadline,&state);
                tokio::pin!(send);
                tokio::select!{
                    biased;
                    _=job.token.cancelled()=>{
                        // 对端取消时，已开始写出的 Fast 帧必须写完，不能再追加 Reject。
                        // 本地暂停或上传权限撤销仍由外层立即中止。
                        if fast && state.started.load(Relaxed) {send.await} else {Err(BtError::Cancelled)}
                    }
                    result=&mut send=> result,
                }
            } => res,
        };
        match result {
            Err(
                BtError::Cancelled
                | BtError::Kernel(crate::Error::Blocked | crate::Error::SharingStopped),
            ) if !state.started.load(Relaxed) => {
                if fast || (task.torrent().file_tree().is_some() && !job.gate.changed()) {
                    writer
                        .control::<BtError>(&job.block.header(16), None)
                        .await?;
                }
                continue;
            }
            Ok(()) => {}
            Err(BtError::Kernel(crate::Error::Paused | crate::Error::Stale))
                if !state.started.load(Relaxed) =>
            {
                if fast {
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
