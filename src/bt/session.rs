//! 一个连接上交替处理 Peer Wire 消息与选片通知。正文读写可双向推进，控制帧与上传帧串行发送。
mod lifecycle;
use super::{
    BLOCK, BtError, Config, Result, Swarm, Task,
    connect::Link,
    extension::{self, Extensions},
    mse::{Mode, Negotiated},
    pex,
    pieces::Piece,
    proof::Query,
    proof_upload, upload,
    wire::{Bits, Block, Event, Reader, frame},
};
use crate::{
    Direction::{Download, Upload},
    Error, Share,
    controller::Lease,
    network::{ChannelLease, NetworkError, direct::Writer},
    storage::Unit,
    transfer::RequestLease,
};
use lifecycle::Cancelled;
pub(super) use lifecycle::{Gate, Progress};
use std::{io, time::Duration};
use tokio::{
    sync::{mpsc, watch},
    time::{Instant, sleep, sleep_until, timeout},
};

/// 底层独立调用遵守外部截止时间，托管连接只限制单次操作。
pub(super) enum Clock {
    Fixed(Instant),
    Managed(Option<std::sync::Arc<super::discovery::Activity>>),
}

impl Clock {
    pub(super) fn deadline(&self, idle: std::time::Duration) -> Instant {
        match self {
            Self::Fixed(at) => *at,
            Self::Managed(_) => Instant::now() + idle,
        }
    }
}

/// 一个已获内存及磁盘窗口的请求。乱序正文保留原窗口，按文件顺序交给校验器。
struct Pending {
    body: Option<Vec<u8>>,
    sent: Instant,
    block: Block,
    window: RequestLease,
    deadline: Instant,
}

enum Prepared {
    Request(Block, RequestLease),
    Sealed(Lease, Unit),
}

struct Session<'a> {
    clock: &'a Clock,
    gate: Gate,
    progress: &'a Progress,
    /// 已向对端通知暂停。等待期间仍处理连接关闭和远端位图。
    parked: bool,
    cancelled: Cancelled,
    pex: Option<pex::Channel>,      // 已验证连接的登记和引荐授权
    extensions: Option<Extensions>, // 仅当前连接协商的扩展编号和发送配额
    mode: Mode,                     // 只对本连接下载并验证的片记录贡献
    swarm: Swarm,                   // 当前连接协商的帧格式，不改变任务的校验要求
    task: &'a Task,
    config: Config,
    link: Link,
    writer: Writer,
    uploads: upload::Queue,
    proofs: mpsc::Sender<proof_upload::Job>, // 有界的反向哈希请求队列
    asking: Option<(Query, Instant)>,        // 单连接一次只等待一组叶块证明
    remote: Bits,
    published: usize,
    changes: watch::Receiver<()>,
    availability: watch::Receiver<()>,
    interested: bool,
    peer_interested: bool,
    choked: bool,
    peer_choked: bool,
    requested: bool, // 每条连接只记录一次正文请求
    piece: Option<Piece>,
    /// 只允许同一 Piece 内流水线，队首始终是下一段待校验正文。
    pending: std::collections::VecDeque<Pending>,
    /// 根据响应速度加性增长、慢响应减半，仍受全局窗口约束。
    depth: usize,
}

pub(super) async fn run(
    task: &Task,
    config: Config,
    socket: crate::network::direct::Stream,
    link: Link,
    negotiated: Negotiated,
    clock: Clock,
) -> Result<()> {
    let utp = socket.utp();
    if matches!(clock, Clock::Managed(_))
        && let Some(stream) = &utp
    {
        stream.retain_bt();
    }
    let gate = match clock {
        Clock::Fixed(_) => Gate::default(),
        Clock::Managed(_) => Gate(Some(link.main.retain_bt()?)),
    };
    let progress = Progress::new();
    let pex = pex::Channel::attach(task, &config, &link, &socket, &negotiated);
    let sender = pex
        .as_ref()
        .filter(|_| negotiated.extended)
        .map(pex::Channel::sender);
    let punches = pex
        .as_ref()
        .filter(|_| negotiated.extended)
        .and_then(|channel| channel.inbox(gate.clone()));
    let (input, output) = socket.into_split();
    let swarm = negotiated.swarm;
    let mode = negotiated.mode;
    let extensions = negotiated.extended.then(Extensions::default);
    let (input, encoder) = negotiated.split(input);
    let writer = Writer::with_encoder(output, task.h.bandwidth(), config.idle_timeout, encoder);
    let mut reader = Reader {
        swarm,
        input,
        budget: task.h.bandwidth(),
        first: true,
    };
    let (uploads, rx) = upload::Queue::new();
    let (proofs, proof_rx) = mpsc::channel(64);
    let source = link.source;
    let mut session = Session {
        clock: &clock,
        gate: gate.clone(),
        progress: &progress,
        parked: false,
        cancelled: Cancelled::default(),
        pex,
        extensions,
        mode,
        swarm,
        proofs,
        asking: None,
        task,
        config,
        link,
        writer: writer.clone(),
        uploads,
        remote: Bits::new(task.torrent().hashes.len()),
        published: 0,
        changes: task.changes(),
        availability: task.h.bandwidth().availability(),
        interested: false,
        peer_interested: false,
        choked: true,
        peer_choked: true,
        requested: false,
        piece: None,
        pending: Default::default(),
        depth: 2,
    };
    super::bt_log!(
        "peer.connected task={} swarm={swarm:?} utp={} mse={}",
        task.id.1,
        utp.is_some(),
        mode != Mode::Plain
    );
    let result = tokio::select! {
        // 同一时刻到期时，优先让请求分支归还窗口并尽力发送 Cancel。
        biased;
        res = session.drive(&mut reader) => res,
        res = progress.monitor(gate.clone(),config.idle_timeout)=>res,
        res = pex::serve(sender,writer.clone(),gate.clone())=>res,
        res = pex::serve_punches(punches,writer.clone())=>res,
        res = upload::serve(task, config, swarm, rx, writer.clone(), &clock,&progress) => res,
        res = proof_upload::serve(task, source, config, proof_rx, writer, &clock), if swarm == Swarm::V2 => res,
    };
    super::bt_log!(
        "peer.closed task={} interested={} choked={} requested={} result={result:?}",
        task.id.1,
        session.interested,
        session.choked,
        session.requested
    );
    // 先释放窗口与选片权，避免等待快照或 µTP 收尾时继续占用正文资源。
    drop(session);
    // 达到倍率会撤销上传通道，仍须送完已经取得许可并计费的前缀。
    if result != Err(BtError::Cancelled)
        || !task
            .h
            .snapshot(task.id)
            .await
            .is_ok_and(|v| v.task.share == Share::TargetReached)
    {
        result?;
    }
    if let Some(stream) = utp {
        tokio::select! {
            biased;
            res=task.revoked()=>return res,
            res=tokio::time::timeout(config.idle_timeout.min(Duration::from_secs(5)),stream.close())=>res.map_err(|_|BtError::Timeout)??,
        }
    }
    Ok(())
}

impl Task {
    pub(super) fn blocked(
        &self,
        source: crate::network::Source,
        direction: crate::Direction,
    ) -> bool {
        self.h.bandwidth().blocked(
            crate::bandwidth::Flow(self.id, crate::Protocol::Bt, direction),
            source.peer().map(|peer| peer.id),
        )
    }
}

impl Session<'_> {
    fn blocked(&self, direction: crate::Direction) -> bool {
        self.task.blocked(self.link.source, direction)
    }

    async fn control(&self, data: Vec<u8>) -> Result<()> {
        self.send(self.writer.control(&data, None), self.link.up.as_ref())
            .await
    }

    async fn send(
        &self,
        write: impl Future<Output = Result<()>>,
        keep_upload: Option<&ChannelLease>,
    ) -> Result<()> {
        let stopped = async {
            self.link.main.cancelled().await;
            // 最后一片可能在发送 HAVE 期间由别的连接提交。上传仍可用时应保留完整控制帧。
            if let Some(up) = keep_upload {
                up.cancelled().await;
            }
        };
        let mut gate = self.gate.clone();
        tokio::pin!(write);
        tokio::select! {
            biased;
            _ = stopped => Err(BtError::Cancelled),
            _ = gate.next(), if !self.parked => {
                // 写锁可能被反向上传占用。暂停时只给在途帧有限的收尾时间。
                timeout(Duration::from_secs(1),write).await.map_err(|_|BtError::Cancelled)?
            }
            res = &mut write => res,
        }
    }

    async fn publish(&mut self, initial: bool) -> Result<()> {
        if self
            .link
            .up
            .as_ref()
            .is_some_and(ChannelLease::is_cancelled)
        {
            self.uploads.cancel(None);
            self.link.up = None;
        }
        if self.parked || self.gate.paused() {
            return Ok(());
        }
        let end = self.task.publication_count();
        if self.link.upload().is_none() && end > 0 {
            // 暂停可能先唤醒反向上传的撤销分支。主通道已失效时不能再申请上传。
            let state = self.task.h.snapshot(self.task.id).await?;
            if self.gate.changed() {
                return Ok(());
            }
            if state.paused_or_deleting() || self.link.main.is_cancelled() {
                return Err(BtError::Cancelled);
            }
            if matches!(state.task.share, Share::Available | Share::Serving) {
                let attached = self
                    .task
                    .h
                    .reverse_upload(self.link.source, &self.link.main)
                    .await;
                // 上传额度不足时保持 choke。后续对端可在独立的上传连接中获取已完成内容。
                match attached {
                    Ok(up) => self.link.up = Some(up),
                    Err(NetworkError::Control(Error::Paused)) if self.gate.changed() => {
                        return Ok(());
                    }
                    Err(NetworkError::Control(Error::Paused)) => return Err(BtError::Cancelled),
                    Err(_) if self.link.main.is_cancelled() => return Err(BtError::Cancelled),
                    Err(NetworkError::Capacity | NetworkError::Control(Error::SharingStopped)) => {}
                    Err(e) => return Err(e.into()),
                }
            }
        }
        let mut local = initial.then(|| Bits::new(self.task.torrent().hashes.len()));
        if self.link.upload().is_some() && self.published < end {
            // 本轮只发布快照内的增量。每个连接至多暂存 4 KiB 索引，避免复制整份做种列表。
            const BATCH: usize = 1024;
            let mut batch = Vec::with_capacity(BATCH.min(end - self.published));
            'publish: while self.published < end {
                self.task
                    .publications(self.published..end.min(self.published + BATCH), &mut batch)?;
                for &index in &batch {
                    if let Some(bits) = &mut local {
                        bits.set(index);
                    } else {
                        if self.gate.changed() {
                            break 'publish;
                        }
                        self.control(frame(4, &index.to_be_bytes())).await?;
                    }
                    self.published += 1;
                }
            }
        }
        if let Some(bits) = local {
            self.send(
                self.writer.stream_control(&bits.frame()),
                self.link.up.as_ref(),
            )
            .await?;
        }
        let choke = !self.peer_interested || self.link.upload().is_none() || self.blocked(Upload);
        if self.peer_choked != choke {
            if choke {
                self.uploads.cancel(None);
            }
            self.control(frame(if choke { 0 } else { 1 }, &[])).await?;
            self.peer_choked = choke;
        }
        Ok(())
    }

    /// 在当前文件段内预取，遇到填充、跨文件边界或新的 v2 证明组先排空旧请求。
    fn prefetch(&self, tail: Block) -> Result<Option<Block>> {
        if self.choked || self.blocked(Download) || self.pending.len() >= self.depth {
            return Ok(None);
        }
        let meta = self.task.torrent();
        let span = tail.range(meta)?;
        let end = meta.span(tail.index)?.end;
        if span.end >= end {
            return Ok(None);
        }
        let index = meta.files.partition_point(|f| f.span.end <= span.start);
        let file = meta.files.get(index).ok_or(BtError::Layout)?;
        if span.end >= file.span.end {
            return Ok(None);
        }
        let mut len = BLOCK.min(self.task.h.max_request_bytes());
        if meta.v2().is_some() {
            len = len.min(BLOCK - ((tail.begin + tail.length) as usize % BLOCK));
        }
        let range = span.end
            ..end
                .min(file.span.end)
                .min(span.end.saturating_add(len as u64));
        let block = Block::from_range(meta, tail.index, &range);
        if self.swarm == Swarm::V2
            && self
                .piece
                .as_ref()
                .ok_or(BtError::Wire)?
                .proof
                .needed(meta, block)?
                .is_some()
        {
            return Ok(None);
        }
        Ok(Some(block))
    }

    async fn plan(&mut self) -> Result<Option<Block>> {
        if self.parked
            || self.gate.changed()
            || self.link.direction != Download
            || self.asking.is_some()
        {
            return Ok(None);
        }
        if let Some(tail) = self.pending.back() {
            return self.prefetch(tail.block);
        }
        let blocked = self.blocked(Download);
        if blocked {
            self.piece = None;
        }
        let want = !blocked && (self.piece.is_some() || self.task.interested(&self.remote));
        if self.interested != want {
            self.control(frame(if want { 2 } else { 3 }, &[])).await?;
            self.interested = want;
        }
        if self.choked || !want {
            return Ok(None);
        }
        if self.piece.is_none() {
            self.piece = self.task.claim(&self.remote);
        }
        let Some(piece) = self.piece.as_mut() else {
            return Ok(None);
        };
        let limit = BLOCK.min(self.task.h.max_request_bytes());
        let range = piece.next(limit)?.ok_or(BtError::Wire)?;
        let meta = self.task.torrent();
        let block = Block::from_range(meta, piece.index, &range);
        if self.swarm == Swarm::V2
            && let Some(query) = piece.proof.needed(meta, block)?
        {
            self.control(query.frame(21, &[])).await?;
            self.asking = Some((
                query,
                Instant::now()
                    + self
                        .config
                        .idle_timeout
                        .min(std::time::Duration::from_secs(30)),
            ));
            return Ok(None);
        }
        Ok(Some(block))
    }

    /// 先一次归还全部窗口及 Piece，再限时通知对端。不会在写锁后悬挂正文资源。
    async fn cancel(&mut self) -> Result<()> {
        let mut frames = Vec::new();
        if let Some((query, _)) = self.asking.take() {
            self.cancelled.proof = Some(query);
        }
        if !self.pending.is_empty() {
            self.cancelled.blocks.clear();
            for pending in self.pending.drain(..) {
                if pending.body.is_none() {
                    self.cancelled.blocks.push(pending.block);
                    frames.extend(pending.block.header(8));
                }
            }
        }
        self.piece = None;
        if self.parked {
            self.uploads.cancel(None);
            if self.interested {
                self.interested = false;
                frames.extend(frame(3, &[]));
            }
            if !self.peer_choked {
                self.peer_choked = true;
                frames.extend(frame(0, &[]));
            }
        }
        if !frames.is_empty() {
            // 若只写出了半帧，只能结束连接，不能再复用流。
            timeout(Duration::from_secs(1), self.control(frames))
                .await
                .map_err(|_| BtError::Cancelled)??;
        }
        Ok(())
    }

    /// 暂停保留位图和已协商的身份。快速暂停再恢复也要先释放旧租约。
    async fn gate_changed(&mut self, paused: bool) -> Result<()> {
        if let Some(channel) = &self.pex {
            channel.reset_punches(self.gate.clone());
        }
        super::bt_log!("peer.pause task={} paused={paused}", self.task.id.1);
        if !self.parked {
            self.parked = true;
            self.cancel().await?;
        }
        if !paused {
            self.parked = false;
            self.publish(false).await?;
        }
        Ok(())
    }

    // 等待名额或窗口时仍接收 choke 与对端上传请求，不丢弃任何已读取的半帧。
    async fn next(&mut self, reader: &mut Reader) -> Result<Event> {
        let task = self.task;
        // 对端请求已排队时，允许它等待本机的上传名额、窗口和令牌。
        // 反向下载已有请求时仍由该请求的截止时间约束首帧，控制帧不会延长它。
        let upload = self.uploads.last_pending();
        let idle = self.config.idle_timeout;
        let expired = async move {
            if let Some(done) = upload {
                done.cancelled().await;
            }
            sleep(idle).await;
        };
        let mut keep_alive =
            matches!(self.clock, Clock::Managed(_)) && idle >= std::time::Duration::from_secs(90);
        let ping = Instant::now() + std::time::Duration::from_secs(90);
        let read = reader.read(task.torrent());
        tokio::pin!(read, expired);
        loop {
            if self.gate.changed() {
                let paused = self.gate.next().await?;
                self.gate_changed(paused).await?;
            }
            let block = self.plan().await?;
            let channel = self.link.main.clone();
            let disk = self.config.disk;
            let deadline = self.clock.deadline(idle);
            let request_timeout = idle.min(std::time::Duration::from_secs(30));
            let progress = self.progress;
            let reserve = async {
                let Some(b) = block else {
                    return std::future::pending().await;
                };
                let _waiting = progress.local_wait();
                let lease = channel.bind(task.h.download_ready(task.id).await?)?;
                let span = b.range(task.torrent())?;
                if b.begin == 0
                    && let Some(unit) = task.h.sealed_unit(&lease, span.start).await?
                {
                    let meta = task.torrent();
                    if unit.range != meta.span(b.index)?
                        || unit.evidence != meta.evidence(b.index)?
                    {
                        return Err(Error::Conflict.into());
                    }
                    return Ok::<_, BtError>(Prepared::Sealed(lease, unit));
                }
                let window = lease.reserve(disk, span, deadline).await?;
                Ok(Prepared::Request(b, window))
            };
            // 只有已经发出的请求计入对端等待。控制消息不能延长该期限。
            let until = self
                .pending
                .front()
                .map(|p| p.deadline)
                .or(self.asking.map(|(_, until)| until));
            let up = self.link.up.clone();
            let upload_stopped = async {
                match up.as_ref() {
                    Some(u) => u.cancelled().await,
                    None => std::future::pending().await,
                }
            };
            tokio::select! {
                biased;
                _ = channel.cancelled() => {
                    if self.link.direction != Download || !self.promote().await? {
                        return Err(BtError::Cancelled);
                    }
                    self.publish(false).await?;
                }
                state=self.gate.next()=> self.gate_changed(state?).await?,
                _ = async{if let Some(at)=until {sleep_until(at).await}}, if until.is_some() => {
                    // 反向上传可能仍持有写锁。超时即将关闭连接时，不能再等半帧写完才收回下载窗口。
                    if self.uploads.last_pending().is_none() {
                        self.cancel().await?;
                    }
                    return Err(BtError::Timeout);
                }
                _ = sleep_until(ping),if keep_alive && !self.parked=>{
                    keep_alive=false;
                    self.control(vec![0;4]).await?;
                }
                _ = upload_stopped => self.publish(false).await?,
                result = &mut read => return result,
                _ = &mut expired, if matches!(self.clock,Clock::Fixed(_)) && (block.is_none() || until.is_some()) => {
                    self.cancel().await?;
                    return Err(BtError::Timeout);
                }
                _ = self.changes.changed() => self.publish(false).await?,
                _ = self.availability.changed() => self.publish(false).await?,
                prepared = reserve => {
                    let (block, window) = match prepared {
                        Err(BtError::Kernel(Error::Paused|Error::Stale)|BtError::Network(NetworkError::Stale)) if self.gate.changed()=>continue,
                        Err(BtError::Kernel(Error::Blocked)) => continue,
                        Err(e) => return Err(e),
                        Ok(Prepared::Sealed(lease, unit)) => {
                            if self.commit(lease, unit, false).await? {
                                return Ok(Event::Eof);
                            }
                            continue;
                        }
                        Ok(Prepared::Request(b, w)) => (b, w),
                    };
                    if self.gate.changed() {continue;}
                    match self.send(self.writer.control(&block.header(6), Some(&window)), None).await {
                        Err(BtError::Kernel(Error::Paused|Error::Stale)|BtError::Network(NetworkError::Stale)) if self.gate.changed()=>continue,
                        Err(BtError::Kernel(Error::Blocked)) => continue,
                        other => other?,
                    }
                    if !self.requested {
                        self.requested = true;
                        super::bt_log!("peer.first_request task={} piece={}", self.task.id.1, block.index);
                    }
                    self.pending.push_back(Pending {
                        sent:Instant::now(),body:None,
                        block,
                        window,
                        deadline: deadline.min(Instant::now()+request_timeout),
                    });
                }
            }
        }
    }

    // 最后一片可能由另一条连接提交。该连接仍在服务上传时，不随下载方向一起退出。
    async fn promote(&mut self) -> Result<bool> {
        let Some(up) = self.link.up.take().filter(|u| !u.is_cancelled()) else {
            return Ok(false);
        };
        let state = self.task.h.snapshot(self.task.id).await?.task;
        if state.download != crate::Download::Completed
            || !matches!(state.share, Share::Available | Share::Serving)
            || up.is_cancelled()
        {
            return Ok(false);
        }
        self.link.main = up;
        self.link.direction = Upload;
        if self.interested {
            self.control(frame(3, &[])).await?;
            self.interested = false;
        }
        Ok(true)
    }

    /// 对端可能已在发回被撤销的块，只允许排空已知的那一段。
    async fn discard(&self, reader: &mut Reader, n: usize) -> Result<bool> {
        tokio::select! {
            biased;
            _=self.link.main.cancelled()=>Err(BtError::Cancelled),
            r=timeout(Duration::from_secs(2),reader.discard(n))=>{r.map_err(|_|BtError::Cancelled)??;Ok(false)}
        }
    }

    async fn receive(&mut self, block: Block, reader: &mut Reader) -> Result<bool> {
        if !self
            .pending
            .iter()
            .any(|p| p.block == block && p.body.is_none())
            && self.cancelled.take(block)
        {
            return self.discard(reader, block.length as usize).await;
        }
        let pending = self
            .pending
            .iter_mut()
            .find(|p| p.block == block && p.body.is_none())
            .ok_or(BtError::Wire)?;
        let lease = pending.window.owner().clone();
        let response = pending.sent.elapsed();
        let mut local_wait = std::time::Duration::ZERO;
        let mut buf = vec![0; block.length as usize];
        let mut pos = 0;
        // 远端等待按整个 Block 累计，逐字节发送也不能无限持有窗口。
        // 本地限速等待不占用该预算，仍受连接撤销和无进展上限保护。
        let mut remaining = self.config.idle_timeout.min(Duration::from_secs(60));
        while pos < buf.len() {
            let waiting = Instant::now();
            tokio::select! {
                biased;
                _ = lease.cancelled() => break,
                res = timeout(remaining, reader.input.readable()) => res.map_err(|_| BtError::Timeout)??,
            }
            remaining = remaining
                .checked_sub(waiting.elapsed())
                .ok_or(BtError::Timeout)?;
            let started = Instant::now();
            let waiting_for_tokens = self.progress.local_wait();
            let result = pending
                .window
                .bt_transfer(buf.len() - pos, |grant| {
                    reader.input.try_read(&mut buf[pos..pos + grant])
                })
                .await;
            drop(waiting_for_tokens);
            local_wait += started.elapsed();
            match result {
                Ok(0) => return Err(BtError::Io(io::ErrorKind::UnexpectedEof)),
                Ok(n) => {
                    pos += n;
                    self.progress.record();
                }
                Err(_) if lease.is_cancelled() => break,
                Err(e) if e.kind() == io::ErrorKind::WouldBlock => continue,
                Err(e) => return Err(e.into()),
            }
        }
        if pos < buf.len() {
            if !self.gate.changed() {
                return Err(BtError::Cancelled);
            }
            drop(lease);
            drop(buf);
            let paused = self.gate.next().await?;
            self.gate_changed(paused).await?;
            self.cancelled.take(block);
            return self.discard(reader, block.length as usize - pos).await;
        }
        pending.body = Some(buf);
        if response < std::time::Duration::from_secs(1) {
            self.depth = (self.depth + 1).min(32);
        } else if response > std::time::Duration::from_secs(3) {
            self.depth = (self.depth / 2).max(1);
        }
        // 回包可能乱序。只有连续前缀能推进摘要、证明组和最终写盘。
        let flushing = Instant::now();
        let _writing = self.progress.local_wait();
        while self.pending.front().is_some_and(|p| p.body.is_some()) {
            let mut pending = self.pending.pop_front().unwrap();
            let block = pending.block;
            let buf = pending.body.take().unwrap();
            let piece = self.piece.as_mut().ok_or(BtError::Wire)?;
            let last =
                block.range(self.task.torrent())?.end == self.task.torrent().span(block.index)?.end;
            piece.proof.received(block, &buf, last)?;
            piece.received(&buf);
            self.task.h.write(pending.window, buf).await?;
        }
        local_wait += flushing.elapsed();
        if !self.pending.is_empty() {
            // 等令牌和写盘期间无法继续读取下一帧，不能把本地等待算作远端停滞。
            for p in &mut self.pending {
                p.deadline += local_wait;
                p.sent += local_wait;
            }
            return Ok(false);
        }
        let piece = self.piece.as_mut().ok_or(BtError::Wire)?;
        if piece.next(BLOCK)?.is_some() {
            // 收到 choke 后仍接收先前请求对应的块，随后把未完成的片让给其他对端。
            if self.choked {
                self.piece = None;
            }
            return Ok(false);
        }
        let unit = piece.unit()?;
        self.commit(lease, unit, true).await
    }

    async fn commit(&mut self, lease: Lease, unit: Unit, downloaded: bool) -> Result<bool> {
        let piece = self.piece.take().ok_or(BtError::Wire)?;
        self.task
            .h
            .verify_unit(&lease, unit)
            .await
            .map_err(|e| match e {
                Error::NotVerified => BtError::Integrity(piece.index),
                Error::HashConflict => BtError::HashConflict(piece.index),
                _ => e.into(),
            })?;
        if downloaded {
            if let Clock::Managed(Some(activity)) = self.clock
                && !activity
                    .verified
                    .swap(true, std::sync::atomic::Ordering::Relaxed)
            {
                super::bt_log!(
                    "peer.verified task={} conn={:?} piece={}",
                    self.task.id.1,
                    self.link.main.connection(),
                    piece.index
                );
            }
            self.task.record_verified(self.mode != Mode::Plain);
        }
        let finished = piece.verified();
        let publication = self.publish(false).await;
        if finished {
            // 先取得独立上传使用权。完成提交将撤销所有下载通道，已授权的上传可以留在原连接。
            self.task.h.complete(&lease).await?;
            publication?;
            return Ok(!self.promote().await?);
        }
        publication?;
        Ok(false)
    }

    async fn drive(&mut self, reader: &mut Reader) -> Result<()> {
        if self.extensions.is_some() {
            self.control(extension::hello_with_holepunch(
                Some(self.task.torrent().info.len()),
                self.pex.as_ref().and_then(pex::Channel::settings),
                self.pex.as_ref().is_some_and(pex::Channel::can_punch),
            ))
            .await?;
        }
        self.publish(true).await?;
        loop {
            match self.next(reader).await? {
                Event::Eof if !self.pending.is_empty() || self.asking.is_some() => {
                    return Err(BtError::Io(io::ErrorKind::UnexpectedEof));
                }
                Event::Eof => return Ok(()),
                Event::KeepAlive => {}
                Event::Extended(_, _) if self.parked => {}
                Event::Extended(id, body) => {
                    let serving = !self.blocked(Upload)
                        && self.link.upload().is_some_and(|c| !c.is_cancelled());
                    let ext = self.extensions.as_mut().ok_or(BtError::Wire)?;
                    match id {
                        0 => {
                            ext.update_with_holepunch(
                                &body,
                                self.pex.as_ref().and_then(pex::Channel::settings).is_some(),
                                self.pex.as_ref().is_some_and(pex::Channel::can_punch),
                            )?;
                            super::bt_log!(
                                "peer.extensions task={} conn={:?} pex={} holepunch={}",
                                self.task.id.1,
                                self.link.main.connection(),
                                ext.pex.is_some(),
                                ext.holepunch.is_some()
                            );
                            if let Some(channel) = &self.pex {
                                channel.negotiate(ext);
                            }
                        }
                        extension::HOLEPUNCH => {
                            if let Some(channel) = &self.pex {
                                channel.holepunch(&body)?;
                            }
                        }
                        extension::PEX => {
                            if let Some(channel) = &mut self.pex {
                                channel.receive(&body)?;
                            }
                        }
                        extension::LOCAL => {
                            let extension::Message::Request(index) = extension::parse(&body)?
                            else {
                                return Err(BtError::Wire);
                            };
                            let response =
                                ext.answer(index, serving.then_some(&self.task.torrent().info))?;
                            if let Some(channel) = self.link.upload().filter(|_| serving) {
                                tokio::select! {
                                    biased;
                                    _ = channel.cancelled() => return Err(BtError::Cancelled),
                                    res = self.control(response) => res?,
                                }
                            } else {
                                self.control(response).await?;
                            }
                        }
                        _ => {}
                    }
                }
                Event::Choke(stop) => {
                    self.choked = stop;
                    // v2 被阻塞时在途请求仍需等 piece 或 reject，不能把匹配的迟到响应当作未请求的数据。
                    if stop
                        && (self.swarm == Swarm::V1
                            || (self.asking.is_none() && self.pending.is_empty()))
                    {
                        self.cancel().await?;
                    }
                }
                Event::Interested(want) => {
                    self.peer_interested = want;
                    if !want {
                        self.uploads.cancel(None);
                    }
                    self.publish(false).await?;
                }
                Event::Bitfield(bits) => self.remote = bits,
                Event::Have(i) => self.remote.set(i),
                Event::HashRequest(_) if self.parked => {}
                Event::HashRequest(query) => {
                    let queued = !self.blocked(Upload)
                        && self.link.upload().is_some_and(|channel| {
                            self.proofs
                                .try_send(proof_upload::Job {
                                    gate: self.gate.clone(),
                                    query,
                                    channel: channel.clone(),
                                })
                                .is_ok()
                        });
                    if !queued {
                        self.control(query.frame(23, &[])).await?;
                    }
                }
                Event::HashResponse(query, nodes) => {
                    if self.asking.is_none_or(|(q, _)| q != query)
                        && self.cancelled.proof == Some(query)
                    {
                        self.cancelled.proof = None;
                        continue;
                    }
                    if self.asking.take().map(|(q, _)| q) != Some(query) {
                        return Err(BtError::Wire);
                    }
                    self.piece
                        .as_mut()
                        .ok_or(BtError::Wire)?
                        .proof
                        .accept(query, nodes)?;
                    if self.choked {
                        self.piece = None;
                    }
                }
                Event::Reject(block) => {
                    if !self.pending.iter().any(|p| p.block == block) && self.cancelled.take(block)
                    {
                        continue;
                    }
                    let i = self
                        .pending
                        .iter()
                        .position(|p| p.block == block && p.body.is_none())
                        .ok_or(BtError::Wire)?;
                    self.pending.remove(i);
                    self.cancel().await?;
                    self.depth = 1;
                    self.remote.clear(block.index);
                }
                Event::Request(_) if self.parked => {}
                Event::Request(b) => {
                    if self.peer_choked || !self.peer_interested || !self.task.shareable(b.index) {
                        if self.swarm == Swarm::V2 {
                            self.control(b.header(16)).await?;
                            continue;
                        }
                        return Err(BtError::Wire);
                    }
                    let channel = self.link.upload().ok_or(BtError::Wire)?;
                    self.uploads.push(b, channel, self.gate.clone())?;
                }
                Event::Cancel(b) => self.uploads.cancel(Some(b)),
                Event::Piece(b) => {
                    if self.receive(b, reader).await? {
                        return Ok(());
                    }
                }
            }
        }
    }
}
