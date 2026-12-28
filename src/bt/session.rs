//! 一个连接上交替处理 Peer Wire 消息与选片通知。正文读写可双向推进，控制帧与上传帧串行发送。
mod extensions;
mod lifecycle;
use super::{
    BtError, Config, Result, Swarm, Task,
    connect::Link,
    extension::{self, Extensions},
    mse::{Mode, Negotiated},
    pex,
    pieces::Reservation,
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
use std::{io, sync::Arc, time::Duration};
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

enum Plan {
    Request(Block),
    Verify(Unit), // 上一个连接在整片写完后、进度提交前中断。
}

enum Prepared {
    Request(Block, RequestLease),
    Verify(Lease, Unit),
}

enum FrameKind {
    Control,
    DownloadRequest,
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
    swarm: Swarm,                   // 当前连接协商的帧格式，不改变任务的校验要求
    task: &'a Task,
    config: &'a Config,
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
    // 每个连接独立选片，未领取前不持有请求窗口。
    cursor: usize,
    piece: Option<Arc<Reservation>>,
    /// 根据响应速度加性增长、慢响应减半，仍受传输窗口约束。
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
    super::diagnostics::connected(task.id, &negotiated, utp.is_some(), false);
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
        swarm,
        proofs,
        asking: None,
        task,
        config: &config,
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
        piece: None,
        cursor: 0,
        depth: 2,
    };
    super::bt_log!(
        "peer.connected task={} swarm={swarm:?} utp={} mse={}",
        task.id.1,
        utp.is_some(),
        mode != Mode::Plain
    );
    // 业务空闲与单个请求的应答时限独立。保活帧不刷新业务空闲。
    let scoped = task.h.network().task_scoped();
    let idle = if scoped {
        config.idle_timeout.min(Duration::from_secs(30))
    } else {
        config.idle_timeout
    };
    let result = tokio::select! {
        // 同一时刻到期时，优先让请求分支归还窗口并尽力发送 Cancel。
        biased;
        res = session.drive(&mut reader) => res,
        res = progress.monitor(gate.clone(),idle) => {
            // 只是没有业务可做时按正常断开处理，不累计对端传输失败。
            if scoped && res == Err(BtError::Timeout) && session.pending_count() == 0 && session.asking.is_none() {
                Ok(())
            } else {res}
        },
        res = pex::serve(sender,writer.clone(),gate.clone())=>res,
        res = pex::serve_punches(punches,writer.clone())=>res,
        res = upload::serve(task, config, swarm, rx, writer.clone(), &clock,&progress) => res,
        res = proof_upload::serve(task, source, config, proof_rx, writer, &clock), if swarm == Swarm::V2 => res,
    };
    super::bt_log!(
        "peer.closed task={} interested={} choked={} result={result:?}",
        task.id.1,
        session.interested,
        session.choked,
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
    fn pending_count(&self) -> usize {
        self.piece.as_ref().map_or(0, |p| p.pending_count())
    }

    fn position(&self, block: Block) -> Option<usize> {
        self.piece.as_ref()?.requests().position(|b| b == block)
    }

    // 仅在写盘和校验过程中临时共享凭证，返回后由连接独占修改。
    fn piece_mut(&mut self) -> Result<&mut Reservation> {
        self.piece
            .as_mut()
            .and_then(Arc::get_mut)
            .ok_or(BtError::Wire)
    }

    fn blocked(&self, direction: crate::Direction) -> bool {
        self.task.blocked(self.link.source, direction)
    }

    async fn control(&self, data: Vec<u8>) -> Result<()> {
        self.send(self.writer.control(&data, None), FrameKind::Control)
            .await
    }

    // 下载撤销后优先保留已有反向上传。没有第二个槽位时，只能接管控制器已转向的名额。
    fn retained_upload(&self) -> Option<ChannelLease> {
        self.link
            .up
            .as_ref()
            .filter(|u| !u.is_cancelled())
            .cloned()
            .or_else(|| self.link.main.completed_bt_upload())
    }

    async fn send(&self, write: impl Future<Output = Result<()>>, kind: FrameKind) -> Result<()> {
        let stopped = async {
            self.link.main.cancelled().await;
            // 等控制预算期间，另一条连接可能提交最后一片。新授权只能送完控制帧。
            if matches!(kind, FrameKind::Control)
                && let Some(up) = self.retained_upload()
            {
                up.cancelled().await;
            }
        };
        let mut gate = self.gate.clone();
        // 暂停只给在途帧有限的收尾时间，期间仍须响应上传撤销。
        let grace = async {
            if gate.next().await.is_ok() {
                sleep(Duration::from_secs(1)).await;
            }
        };
        tokio::select! {
            biased;
            _ = stopped => Err(BtError::Cancelled),
            _ = grace, if !self.parked => Err(BtError::Cancelled),
            res = write => res,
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
            if state.paused_or_deleting() {
                return Err(BtError::Cancelled);
            }
            if matches!(state.task.share, Share::Available | Share::Serving) {
                let attached = if self.link.main.is_cancelled() {
                    Err(NetworkError::Stale)
                } else {
                    self.task
                        .h
                        .reverse_upload(self.link.source, &self.link.main)
                        .await
                };
                // 上传额度不足时保持 choke。后续对端可在独立的上传连接中获取已完成内容。
                match attached {
                    Ok(up) => self.link.up = Some(up),
                    Err(NetworkError::Control(Error::Paused)) if self.gate.changed() => {
                        return Ok(());
                    }
                    Err(NetworkError::Control(Error::Paused)) => return Err(BtError::Cancelled),
                    Err(_) if self.link.main.is_cancelled() => {
                        self.link.up = Some(
                            self.link
                                .main
                                .completed_bt_upload()
                                .ok_or(BtError::Cancelled)?,
                        );
                    }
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
                FrameKind::Control,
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

    /// 在当前片内补充请求。发送位置由本次领取的游标记录，与响应返回的先后无关。
    async fn plan(&mut self) -> Result<Option<Plan>> {
        if self.parked
            || self.gate.changed()
            || self.link.direction != Download
            || self.asking.is_some()
            || self.pending_count() >= self.depth
        {
            return Ok(None);
        }
        let blocked = self.blocked(Download);
        if blocked {
            if self.pending_count() != 0 {
                return Ok(None);
            }
            self.piece = None;
        }
        let want =
            !blocked && (self.piece.is_some() || self.task.interested(&self.remote, self.cursor));
        if self.interested != want {
            self.control(frame(if want { 2 } else { 3 }, &[])).await?;
            self.interested = want;
        }
        if self.choked || !want {
            return Ok(None);
        }
        if self.piece.is_none() {
            self.piece = self.task.claim(&self.remote, &mut self.cursor);
        }
        let Some(piece) = self.piece.as_ref() else {
            return Ok(None);
        };
        let Some(range) = piece.next(self.task.h.max_request_bytes()) else {
            return if self.pending_count() == 0 {
                Ok(Some(Plan::Verify(piece.unit()?)))
            } else {
                Ok(None)
            };
        };
        let meta = self.task.torrent();
        let block = Block::from_range(meta, piece.index, &range);
        if self.swarm == Swarm::V2
            && let Some(query) = piece.proof.needed(meta, block)?
        {
            if self.pending_count() != 0 {
                return Ok(None);
            }
            self.send(
                self.writer.control(&query.frame(21, &[]), None),
                FrameKind::DownloadRequest,
            )
            .await?;
            self.progress.record();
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
        Ok(Some(Plan::Request(block)))
    }

    /// 先一次归还全部窗口及 Piece，再限时通知对端。不会在写锁后悬挂正文资源。
    async fn cancel(&mut self) -> Result<()> {
        let mut frames = Vec::new();
        if let Some((query, _)) = self.asking.take() {
            self.cancelled.proof = Some(query);
        }
        if let Some(piece) = &self.piece
            && piece.pending_count() != 0
        {
            self.cancelled.blocks.clear();
            for block in piece.requests() {
                self.cancelled.blocks.push(block);
                frames.extend(block.header(8));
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
        // 下载有在途数据时按整片的最后进度计时，控制帧不会延长期限。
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
            let plan = self.plan().await?;
            let waiting = plan.is_none();
            let channel = self.link.main.clone();
            let disk = self.config.disk;
            let deadline = self.clock.deadline(idle);
            let progress = self.progress;
            let reserve = async {
                let Some(plan) = plan else {
                    return std::future::pending().await;
                };
                let _waiting = progress.local_wait();
                let lease = channel.bind(task.h.download_ready(task.id).await?)?;
                let b = match plan {
                    Plan::Request(block) => block,
                    Plan::Verify(unit) => return Ok(Prepared::Verify(lease, unit)),
                };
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
                    return Ok::<_, BtError>(Prepared::Verify(lease, unit));
                }
                let window = lease.reserve(disk, span, deadline).await?;
                Ok(Prepared::Request(b, window))
            };
            // 申请本地窗口时不计对端超时。所有在途请求共享一个分片停滞期限。
            let until = self
                .piece
                .as_ref()
                .and_then(|p| p.stall_deadline(idle))
                .map(|at| at.min(deadline))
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
                    if let Some(p) = &self.piece {
                        crate::diagnostics::bt(self.task.id,"piece_timeout",true,format_args!("piece={} inflight={} elapsed_ms={}",p.index,p.pending_count(),p.started_at.elapsed().as_millis()));
                        super::bt_log!("piece.timeout task={} piece={} pending={} elapsed_ms={}",
                            self.task.id.1, p.index, p.pending_count(), p.started_at.elapsed().as_millis());
                    }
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
                _ = &mut expired, if matches!(self.clock,Clock::Fixed(_)) && (waiting || until.is_some()) => {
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
                        Ok(Prepared::Verify(lease, unit)) => {
                            if self.commit(lease, unit, false).await? {
                                return Ok(Event::Eof);
                            }
                            continue;
                        }
                        Ok(Prepared::Request(b, w)) => (b, w),
                    };
                    if self.gate.changed() {continue;}
                    match self.send(self.writer.control(&block.header(6), Some(&window)), FrameKind::DownloadRequest).await {
                        Err(BtError::Kernel(Error::Paused|Error::Stale)|BtError::Network(NetworkError::Stale)) if self.gate.changed()=>continue,
                        Err(BtError::Kernel(Error::Blocked)) => continue,
                        other => other?,
                    }
                    self.progress.record();
                    self.piece_mut()?.sent(block, window);
                }
            }
        }
    }

    // 最后一片可能由另一条连接提交。该连接仍在服务上传时，不随下载方向一起退出。
    async fn promote(&mut self) -> Result<bool> {
        let Some(up) = self.retained_upload() else {
            return Ok(false);
        };
        let state = self.task.h.snapshot(self.task.id).await?.task;
        if state.download != crate::Download::Completed
            || !matches!(state.share, Share::Available | Share::Serving)
            || up.is_cancelled()
        {
            return Ok(false);
        }
        self.link.up = None;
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
        let Some(index) = self.position(block) else {
            if self.cancelled.take(block) {
                return self.discard(reader, block.length as usize).await;
            }
            return Err(BtError::Wire);
        };
        let (response, window) = self.piece_mut()?.response(index)?;
        let lease = window.owner().clone();
        let mut left = block.length as usize;
        let result = self.read_body(reader, window, &mut left).await;
        if left == 0 {
            self.piece_mut()?.remove_request(index);
        }
        let local_wait = match result {
            Ok(wait) => wait,
            Err(BtError::Cancelled | BtError::Kernel(Error::Stale)) if self.gate.changed() => {
                // 读到半帧时暂停，先释放全部请求和片，再跳过该帧剩余字节。
                drop(lease);
                let paused = self.gate.next().await?;
                self.gate_changed(paused).await?;
                if left > 0 {
                    self.cancelled.take(block);
                    return self.discard(reader, left).await;
                }
                return Ok(false);
            }
            Err(e) => return Err(e),
        };

        // 半帧、写盘失败或任务撤销都不会走到这里。已收字节数不能替代整块完成标识。
        self.piece_mut()?
            .written(block.begin..block.begin + block.length)?;
        if response < Duration::from_secs(1) {
            self.depth = (self.depth + 1).min(32);
        } else if response > Duration::from_secs(3) {
            self.depth = (self.depth / 2).max(1);
        }
        let limit = self.task.h.max_request_bytes();
        let piece = self.piece_mut()?;
        if piece.pending_count() != 0 {
            // 本地令牌和写盘等待只从响应速度统计中扣除。
            piece.exclude_local_wait(local_wait);
            return Ok(false);
        }
        if piece.next(limit).is_some() {
            // 收到 choke 后仍接收先前请求对应的块，随后把未完成的片让给其他对端。
            if self.choked {
                self.piece = None;
            }
            return Ok(false);
        }
        let unit = piece.unit()?;
        self.commit(lease, unit, true).await
    }

    /// 每次读取只保留当前 I/O 的缓冲，输入层按协商结果原地解密，写完即复用。
    async fn read_body(
        &self,
        reader: &mut Reader,
        mut window: RequestLease,
        left: &mut usize,
    ) -> Result<Duration> {
        let piece = self.piece.as_ref().ok_or(BtError::Wire)?;
        let mut buf = Vec::new();
        let mut local_wait = Duration::ZERO;
        // 累计远端等待读取的时间，防止缓慢发送单字节一直占用请求窗口。
        let mut remaining = self.config.idle_timeout.min(Duration::from_secs(60));
        while *left > 0 {
            let waiting = Instant::now();
            tokio::select! {
                biased;
                _ = window.cancelled() => return Err(BtError::Cancelled),
                res = timeout(remaining, reader.input.readable()) => res.map_err(|_| BtError::Timeout)??,
            }
            remaining = remaining
                .checked_sub(waiting.elapsed())
                .ok_or(BtError::Timeout)?;
            let started = Instant::now();
            let _local = self.progress.local_wait();
            let result = window
                .bt_transfer(*left, |grant| {
                    if buf.len() < grant {
                        buf.resize(grant, 0);
                    }
                    reader.input.try_read(&mut buf[..grant])
                })
                .await;
            match result {
                Ok(0) => return Err(BtError::Io(io::ErrorKind::UnexpectedEof)),
                Ok(n) => {
                    *left -= n;
                    self.progress.record();
                    (window, buf) = self
                        .task
                        .h
                        .write_chunk(window, buf, n, piece.clone())
                        .await?;
                }
                Err(_) if window.owner().is_cancelled() => return Err(BtError::Cancelled),
                Err(e) if e.kind() == io::ErrorKind::WouldBlock => {}
                Err(e) => return Err(e.into()),
            }
            local_wait += started.elapsed();
        }
        Ok(local_wait)
    }

    async fn commit(&mut self, lease: Lease, unit: Unit, downloaded: bool) -> Result<bool> {
        let mut piece = self.piece.take().ok_or(BtError::Wire)?;
        // 整片回读、校验和断点提交都在本地完成，超时不应计为对端无响应。
        let verifying = self.progress.local_wait();
        let result = self
            .task
            .h
            .verify_holding(&lease, unit, piece.clone())
            .await;
        drop(verifying);
        match result {
            Ok(()) => {}
            Err(Error::NotVerified) => {
                let owned = Arc::get_mut(&mut piece).ok_or(BtError::Wire)?;
                let retry = owned.retry_inherited();
                crate::diagnostics::bt(
                    self.task.id,
                    "verify_failed",
                    true,
                    format_args!("piece={} retry_inherited={retry}", owned.index),
                );
                if !retry {
                    owned.reset();
                    return Err(BtError::Integrity(piece.index));
                }
                // 保留当前连接和它已写完的块。继承标识已清空，不会再次补同一批块。
                if !self.choked {
                    self.piece = Some(piece);
                }
                return Ok(false);
            }
            Err(Error::HashConflict) => {
                Arc::get_mut(&mut piece).ok_or(BtError::Wire)?.reset();
                return Err(BtError::HashConflict(piece.index));
            }
            Err(error) => return Err(error.into()),
        }
        if downloaded
            && let Clock::Managed(Some(activity)) = self.clock
            && !activity
                .verified
                .swap(true, std::sync::atomic::Ordering::Relaxed)
        {
            crate::diagnostics::bt(
                self.task.id,
                "peer_verified",
                false,
                format_args!("piece={}", piece.index),
            );
            super::bt_log!(
                "peer.verified task={} conn={:?} piece={} cross_file={}",
                self.task.id.1,
                self.link.main.connection(),
                piece.index,
                piece.is_cross_file()
            );
        }
        let finished = piece.verified();
        let publication = self.publish(false).await;
        if finished {
            // 完成会撤销下载授权。已有上传通道或原位改为上传的通道可继续使用。
            self.task.finish_download(Some(&lease)).await?;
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
                Event::Eof if self.pending_count() != 0 || self.asking.is_some() => {
                    return Err(BtError::Io(io::ErrorKind::UnexpectedEof));
                }
                Event::Eof => return Ok(()),
                Event::KeepAlive => {}
                Event::Extended(id, body) => self.extended(id, &body).await?,
                Event::Choke(stop) => {
                    self.choked = stop;
                    // v2 被阻塞时在途请求仍需等 piece 或 reject，不能把匹配的迟到响应当作未请求的数据。
                    if stop
                        && (self.swarm == Swarm::V1
                            || (self.asking.is_none() && self.pending_count() == 0))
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
                    self.piece_mut()?.proof.accept(query, nodes)?;
                    if self.choked {
                        self.piece = None;
                    }
                }
                Event::Reject(block) => {
                    let Some(i) = self.position(block) else {
                        if self.cancelled.take(block) {
                            continue;
                        }
                        return Err(BtError::Wire);
                    };
                    self.piece_mut()?.remove_request(i);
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
