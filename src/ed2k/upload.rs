//! 本机排名与对端排队互不影响。每项申请先排本地队列，真正读取时仍须逐次通过核验和共享窗口。
use super::{
    Config, Ed2kError, Result, Task, block,
    wire::{ACCEPT, RANK, RANK_EXT, message},
};
use crate::{
    Error,
    network::{ChannelLease, Source, direct::Writer},
};
use std::{
    collections::VecDeque,
    io,
    ops::Range,
    sync::{
        Arc, Mutex,
        atomic::{AtomicBool, Ordering},
    },
};
use tokio::{
    sync::{Notify, mpsc, watch},
    time::{Instant, timeout},
};
use tokio_util::sync::CancellationToken;

#[derive(Clone, Default)]
pub(super) struct Waiting(Arc<Mutex<VecDeque<Source>>>);

struct Ticket {
    queue: Waiting,
    source: Source,
}
impl Ticket {
    fn enter(task: &Task, source: Source) -> Result<Self> {
        let queue = task.h.ed2k.waiting.clone();
        {
            let mut waiting = queue.0.lock().unwrap();
            if waiting.len() >= u16::MAX as usize || waiting.contains(&source) {
                return Err(Error::Busy.into());
            }
            waiting.push_back(source);
        }
        Ok(Self { queue, source })
    }
    fn rank(&self) -> u16 {
        self.queue
            .0
            .lock()
            .unwrap()
            .iter()
            .position(|s| *s == self.source)
            .map_or(0, |i| (i + 1) as u16)
    }
}
impl Drop for Ticket {
    fn drop(&mut self) {
        self.queue.0.lock().unwrap().retain(|s| *s != self.source);
    }
}

struct Client {
    refresh: Arc<Notify>, // 唤醒同一排队项，不能新建上传作业
    retry_at: Instant,    // 对端连续请求时限制排名回复
    tx: mpsc::Sender<Range<u64>>,
    cancel: CancellationToken,
    accepted: Arc<AtomicBool>,
}
impl Drop for Client {
    fn drop(&mut self) {
        self.cancel.cancel();
    }
}
pub(super) struct Queue {
    tx: mpsc::Sender<Job>,
    current: Option<Client>,
}
pub(super) struct Job {
    refresh: Arc<Notify>, // 仅在等待上传名额期间生效
    ticket: Ticket,
    rx: mpsc::Receiver<Range<u64>>,
    cancel: CancellationToken,
    accepted: Arc<AtomicBool>,
    channel: ChannelLease,
    compress: bool,
    mule: bool,
    anchor: u64,
}
impl Queue {
    pub fn new() -> (Self, mpsc::Receiver<Job>) {
        let (tx, rx) = mpsc::channel(1);
        (Self { tx, current: None }, rx)
    }
    pub fn cancel(&mut self) {
        self.current = None;
    }
    pub fn start(
        &mut self,
        task: &Task,
        source: Source,
        channel: &ChannelLease,
        compress: bool,
        mule: bool,
    ) -> Result<()> {
        let now = Instant::now();
        if let Some(client) = &mut self.current {
            if !client.accepted.load(Ordering::Acquire) && now >= client.retry_at {
                client.retry_at = now + super::queue::INTERVAL;
                client.refresh.notify_one();
            }
            return Ok(());
        }
        let anchor = task.anchor().ok_or(Ed2kError::Unavailable)?;
        let ticket = Ticket::enter(task, source)?;
        let (tx, rx) = mpsc::channel(9);
        let cancel = CancellationToken::new();
        let accepted = Arc::new(AtomicBool::new(false));
        let refresh = Arc::new(Notify::new());
        self.tx
            .try_send(Job {
                refresh: refresh.clone(),
                ticket,
                rx,
                cancel: cancel.clone(),
                accepted: accepted.clone(),
                channel: channel.clone(),
                compress,
                mule,
                anchor,
            })
            .map_err(|_| Error::Busy)?;
        self.current = Some(Client {
            refresh,
            retry_at: now + super::queue::INTERVAL,
            tx,
            cancel,
            accepted,
        });
        Ok(())
    }
    pub fn request(&self, task: &Task, ranges: Vec<Range<u64>>) -> Result<()> {
        let client = self.current.as_ref().ok_or(Ed2kError::Wire)?;
        if !client.accepted.load(Ordering::Acquire)
            || ranges
                .iter()
                .any(|r| !task.available((r.start / super::PART_SIZE) as usize))
        {
            return Err(Ed2kError::Wire);
        }
        for r in ranges {
            client.tx.try_send(r).map_err(|_| Error::Busy)?;
        }
        Ok(())
    }
}

struct Service<'a> {
    task: &'a Task,
    config: Config,
    writer: &'a Writer,
    channel: &'a ChannelLease,
    compress: bool,
    deadline: Option<Instant>,
    busy: &'a watch::Sender<bool>,
}

impl Service<'_> {
    async fn send(&self, range: Range<u64>, partial: &mut bool) -> Result<()> {
        let h = &self.task.h;
        let lease = self
            .channel
            .bind(h.upload_ready(self.task.id, range.clone()).await?)?;
        let mut start = range.start;
        let until = self
            .deadline
            .unwrap_or_else(|| Instant::now() + self.config.idle_timeout);
        while start < range.end {
            let end = range
                .end
                .min(start.saturating_add(h.max_request_bytes() as u64));
            let window = lease.reserve(self.config.disk, start..end, until).await?;
            let buf = h.read_upload(window).await?;
            let (mut buf, packed) = if self.compress
                && start == range.start
                && end == range.end
                && buf.remaining() >= 64
            {
                buf.compress_ed2k(self.config.disk, until).await?
            } else {
                (buf, false)
            };
            let total = packed.then_some(buf.remaining());
            while buf.remaining() > 0 {
                let amount = buf.remaining().min(10_240);
                let span = if packed {
                    range.clone()
                } else {
                    start..start + amount as u64
                };
                let header = block::response(self.task.file.hash, &span, total, amount);
                let mut frame = self
                    .writer
                    .frame(&header, &CancellationToken::new())
                    .await?;
                if lease.is_cancelled() {
                    return Err(Ed2kError::Cancelled);
                }
                let mut left = amount;
                while left != 0 {
                    frame.writable().await?;
                    match buf
                        .send(|data| frame.try_write(&data[..left.min(data.len())], partial))
                        .await
                    {
                        Ok(n) => left -= n,
                        Err(e) if e.kind() == io::ErrorKind::WouldBlock => {
                            tokio::task::yield_now().await
                        }
                        Err(e) => return Err(e.into()),
                    }
                }
                *partial = false;
                start += amount as u64;
            }
            start = end;
        }
        Ok(())
    }
    async fn run(&self, job: Job, partial: &mut bool) -> Result<()> {
        let Job {
            ticket,
            mut rx,
            accepted,
            anchor,
            refresh,
            mule,
            ..
        } = job;
        // 只创建一份调度请求，重询期间保留它在本机等待队列中的位置。
        let ready = self.task.h.upload_ready(self.task.id, anchor..anchor + 1);
        tokio::pin!(ready);
        let admission = loop {
            let rank = ticket.rank();
            *partial = true;
            if mule {
                let mut data = [0; 12];
                data[..2].copy_from_slice(&rank.to_le_bytes());
                message(self.writer, RANK_EXT, &data).await?;
            } else {
                message(self.writer, RANK, &u32::from(rank).to_le_bytes()).await?;
            }
            *partial = false;
            tokio::select! {
                biased;
                result=&mut ready=>break self.channel.bind(result?)?,
                _=refresh.notified()=>{}
            }
        };
        if admission.is_blocked() {
            return Err(Error::Blocked.into());
        }
        drop(ticket);
        *partial = true;
        accepted.store(true, Ordering::Release);
        message(self.writer, ACCEPT, &[]).await?;
        *partial = false;
        self.busy.send_replace(false);
        // 等待首次合法请求期间保留已通知对端的名额。取数阶段改用实际请求的授权范围。
        let first = timeout(self.config.idle_timeout, rx.recv())
            .await
            .map_err(|_| Ed2kError::Timeout)?;
        drop(admission);
        let mut next = first;
        while let Some(range) = next {
            self.busy.send_replace(true);
            self.send(range, partial).await?;
            self.busy.send_replace(false);
            next = rx.recv().await;
        }
        Ok(())
    }
}
pub(super) async fn serve(
    task: &Task,
    config: Config,
    writer: Writer,
    mut rx: mpsc::Receiver<Job>,
    busy: watch::Sender<bool>,
    deadline: Option<Instant>,
) -> Result<()> {
    while let Some(job) = rx.recv().await {
        busy.send_replace(true);
        let channel = job.channel.clone();
        let token = job.cancel.clone();
        let service = Service {
            task,
            config,
            writer: &writer,
            channel: &channel,
            compress: job.compress,
            busy: &busy,
            deadline,
        };
        let mut partial = false;
        let result = tokio::select! {
            biased;
            _ = token.cancelled() => Err(Ed2kError::Cancelled),
            _ = channel.cancelled() => Err(Ed2kError::Cancelled),
            result = service.run(job,&mut partial) => result,
        };
        busy.send_replace(false);
        match result {
            Err(Ed2kError::Cancelled) if !partial => continue,
            other => other?,
        }
    }
    Ok(())
}
