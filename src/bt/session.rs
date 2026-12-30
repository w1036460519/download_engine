//! 一个连接上交替处理 Peer Wire 消息与选片通知。正文读写可双向推进，控制帧与上传帧串行发送。
mod extensions;
mod lifecycle;
use super::{
    BtError, Config, Result, Task,
    connect::Link,
    diagnostics::{Step, Trace, WireStage},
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

enum Prepared {
    Request(Block, RequestLease),
    Verify(Lease, Unit),
}

enum FrameKind {
    Control,
    DownloadRequest,
}

enum Wake<'a> {
    Managed(&'a tokio::sync::Notify),
    Direct(watch::Receiver<Option<BtError>>),
}
impl Wake<'_> {
    async fn changed(&mut self) {
        match self {
            Self::Managed(signal) => signal.notified().await,
            Self::Direct(rx) => {
                let _ = rx.changed().await;
            }
        }
    }
}

struct Session<'a> {
    trace: Trace,
    clock: &'a Clock,
    gate: Gate,
    progress: &'a Progress,
    /// 已向对端通知暂停。等待期间仍处理连接关闭和远端位图。
    parked: bool,
    cancelled: Cancelled,
    pex: Option<pex::Channel>,      // 已验证连接的登记和引荐授权
    extensions: Option<Extensions>, // 仅当前连接协商的扩展编号和发送配额

    task: &'a Task,
    config: &'a Config,
    link: Link,
    writer: Writer,
    uploads: upload::Queue,
    proofs: mpsc::Sender<proof_upload::Job>, // 有界的反向哈希请求队列
    asking: Option<(Query, Instant)>,        // 单连接一次只等待一组叶块证明
    remote: Bits,
    /// 仅当前连接有效的本地复查期限及文件选择代次。
    resource_recheck: Option<(Instant, u64)>,
    published: usize,
    changes: Wake<'a>,
    availability: watch::Receiver<()>,
    interested: bool,
    peer_interested: bool,
    choked: bool,
    peer_choked: bool,
    fast: Option<super::fast::FastExtension>,
    // 每个连接独立选片，未领取前不持有请求窗口。
    peer_id: super::resume::PeerId,
    piece: Option<Arc<Reservation>>,
    status: Arc<crate::network::PeerStatus>,
    proof: super::proof::Check,
}

pub(super) async fn run(
    task: &Task,
    config: Config,
    socket: crate::network::direct::Stream,
    link: Link,
    negotiated: Negotiated,
    clock: Clock,
    from_pex: bool,
) -> Result<()> {
    let utp = socket.utp();
    if matches!(clock, Clock::Managed(_))
        && let Some(stream) = &utp
    {
        stream.retain_bt();
    }
    let status = match &clock {
        Clock::Managed(Some(activity)) => activity.state.clone(),
        _ => Arc::default(),
    };

    let conn = super::diagnostics::connected(task.id, &negotiated, utp.is_some(), false);
    if matches!(clock, Clock::Managed(_)) {
        link.main
            .register_bt(config.peer_id, negotiated.peer_id, conn, status.clone())?;
    }
    let managed = match &clock {
        Clock::Managed(Some(a)) => {
            a.peer.timing.lock().unwrap().connected();
            Some(&a.peer)
        }
        _ => None,
    };
    let peer_id = task.source_id(socket.peer_addr()?, managed);
    let pex = pex::Channel::attach(task, &config, &link, &socket, &negotiated);
    if from_pex {
        crate::diagnostics::bt(
            task.id,
            "peer_step",
            false,
            format_args!("state=PexConnected conn={conn} peer={peer_id:016x}"),
        );
    }
    let (input, output) = socket.into_split();
    let tree = task.torrent().file_tree().is_some();

    let remote_id = negotiated.peer_id;
    let mode = negotiated.mode;
    let extensions = negotiated.extended.then(Extensions::default);
    let fast = negotiated.fast;
    let (input, encoder) = negotiated.split(input);
    let writer = Writer::with_encoder(output, task.h.bandwidth(), config.idle_timeout, encoder);
    let reader = Reader {
        fast,
        tree,
        input,
        budget: task.h.bandwidth(),
        first: true,
        frame_kind: None,
        skipped: 0,
    };
    let wire = Established {
        fast: fast.then(Default::default),
        reader,
        writer,
        extensions,
        conn,
        mode,
        remote_id,
        remote: Bits::new(task.torrent().hashes.len()),
        choked: true,
        peer_interested: false,
    };
    drive_established(
        task, config, link, clock, peer_id, status, wire, pex, utp, false,
    )
    .await
}

pub(crate) struct Established {
    pub(super) fast: Option<super::fast::FastExtension>,
    pub(super) reader: Reader,
    pub(super) writer: Writer,
    pub(super) remote: Bits,
    pub(super) extensions: Option<Extensions>,
    pub(super) remote_id: [u8; 20],
    pub(super) conn: u32,
    pub(super) mode: Mode,
    pub(super) choked: bool,
    pub(super) peer_interested: bool,
}

#[allow(clippy::too_many_arguments)]
pub(super) async fn drive_established(
    task: &Task,
    config: Config,
    link: Link,
    clock: Clock,
    peer_id: super::resume::PeerId,
    status: Arc<crate::network::PeerStatus>,
    wire: Established,
    pex: Option<pex::Channel>,
    utp: Option<crate::network::utp::Stream>,
    resumed: bool,
) -> Result<()> {
    let Established {
        fast,
        mut reader,
        writer,
        remote,
        extensions,
        conn,
        mode,
        choked,
        peer_interested,
        ..
    } = wire;
    let tree = reader.tree;
    let negotiated_fast = reader.fast;
    let gate = match clock {
        Clock::Fixed(_) => Gate::default(),
        Clock::Managed(_) => Gate(Some(link.main.retain_bt()?)),
    };
    let progress = Progress::new();
    let sender = pex
        .as_ref()
        .filter(|_| extensions.is_some())
        .map(|channel| channel.sender(conn));
    if resumed && let (Some(channel), Some(ext)) = (&pex, &extensions) {
        channel.negotiate(ext);
    }
    let punches = pex
        .as_ref()
        .filter(|_| extensions.is_some())
        .and_then(|channel| channel.inbox(gate.clone()));
    let (uploads, rx) = upload::Queue::new();
    let (proofs, proof_rx) = mpsc::channel(64);
    let source = link.source;
    let mut session = Session {
        fast,
        trace: Trace::new(conn),
        clock: &clock,
        gate: gate.clone(),
        progress: &progress,
        parked: false,
        cancelled: Cancelled::default(),
        pex,
        extensions,
        proofs,
        asking: None,
        task,
        config: &config,
        link,
        writer: writer.clone(),
        uploads,
        resource_recheck: None,
        remote,
        published: 0,
        changes: match &clock {
            Clock::Managed(Some(peer)) => Wake::Managed(&peer.wakeup),
            _ => Wake::Direct(task.changes()),
        },
        availability: task.h.bandwidth().availability(),
        interested: false,
        peer_interested,
        choked,
        peer_choked: true,
        piece: None,
        peer_id,
        status,
        proof: Default::default(),
    };
    if resumed {
        task.announce(&session.remote, peer_id, None);
        session.status.idle(choked);
        session.log_availability();
        crate::diagnostics::bt(task.id, "peer_reused", false, format_args!("conn={conn}"));
    }
    super::bt_log!(
        "peer.connected task={} utp={} mse={}",
        task.id.1,
        utp.is_some(),
        mode != Mode::Plain
    );
    let scoped = task.h.network().task_scoped();
    let idle = config.idle_timeout;
    // App 中健康的空闲连接只在有待拨候选时回收。独立调用保留其配置的期限。
    let monitor_idle = !scoped || session.link.direction == Upload;
    let mut idle_exit = false;
    let result = tokio::select! {
        // 同一时刻到期时，优先让请求分支归还窗口并尽力发送 Cancel。
        biased;
        res = session.drive(&mut reader,resumed) => res,
        res = progress.monitor(gate.clone(),idle), if monitor_idle => {
            idle_exit = res == Err(BtError::Timeout);
            res
        },
        res = pex::serve(sender,writer.clone(),gate.clone())=>res,
        res = pex::serve_punches(punches,writer.clone())=>res,
        res = upload::serve(task, config, rx, writer.clone(), &clock,&progress, negotiated_fast) => res,
        res = proof_upload::serve(task, source, config, proof_rx, writer, &clock), if tree => res,
    };
    super::bt_log!(
        "peer.closed task={} interested={} choked={} result={result:?}",
        task.id.1,
        session.interested,
        session.choked,
    );
    // 先释放窗口与选片权，避免等待快照或 µTP 收尾时继续占用正文资源。
    let reason = match &result {
        _ if idle_exit => "Idle",
        Ok(()) => "Normal",
        Err(BtError::Timeout) => "Timeout",
        Err(BtError::Io(_)) => "Io",
        Err(BtError::Wire) => "Wire",
        Err(BtError::Cancelled) => "Cancelled",
        Err(_) => "Other",
    };
    if result == Err(BtError::Wire) {
        let kind = reader.frame_kind.map_or(256, u16::from);
        crate::diagnostics::bt(
            task.id,
            "wire_error",
            true,
            format_args!(
                "conn={conn} state=Wire reason={:?} kind={kind}",
                session.trace.wire
            ),
        );
    }
    crate::diagnostics::bt(
        task.id,
        "peer_closed",
        false,
        format_args!(
            "conn={conn} reason={reason} running={} interested={} choked={} inflight={} download={}",
            session.status.is_running(),
            session.interested,
            session.choked,
            session.pending_count(),
            session.link.direction == Download
        ),
    );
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
    fn adaptive(&self) -> Option<&std::sync::Mutex<super::adaptive::PeerTiming>> {
        match &self.clock {
            Clock::Managed(Some(a)) if self.task.h.network().task_scoped() => Some(&a.peer.timing),
            _ => None,
        }
    }
    fn request_budget(&self) -> Duration {
        self.config
            .idle_timeout
            .min(self.adaptive().map_or(Duration::from_secs(30), |t| {
                t.lock().unwrap().budget(super::adaptive::Operation::Block)
            }))
    }
    fn stalled(&self) {
        if let Some(t) = self.adaptive() {
            t.lock().unwrap().timeout(Instant::now(), false);
        } else {
            self.backoff();
        }
    }

    fn pending_count(&self) -> usize {
        usize::from(self.pending().is_some())
    }
    fn pending(&self) -> Option<Block> {
        self.piece.as_ref()?.pending()
    }
    fn release(&mut self) {
        self.piece = None;
        self.status.idle(self.choked);
    }
    fn backoff(&self) {
        if let Some(t) = self.adaptive() {
            t.lock().unwrap().error(Instant::now(), false, 10);
        } else if matches!(self.clock, Clock::Managed(_)) {
            self.task
                .defer_peer(self.peer_id, crate::backoff::BT_TRANSPORT.step);
        }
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
            let initial_frame = if self.fast.is_some() {
                match bits.count() {
                    0 => frame(15, &[]),
                    n if n == self.task.torrent().hashes.len() => frame(14, &[]),
                    _ => bits.frame(),
                }
            } else {
                bits.frame()
            };
            self.send(
                self.writer.stream_control(&initial_frame),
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

    /// 在当前片内补充请求。连接只持有自己的预领块和请求窗口。
    async fn plan(&mut self) -> Result<Option<Block>> {
        if self.parked
            || self.gate.changed()
            || self.link.direction != Download
            || self.asking.is_some()
            || self.pending().is_some()
        {
            return Ok(None);
        }
        if self.task.delayed(self.peer_id).is_some() {
            return Ok(None);
        }
        let blocked = self.blocked(Download);
        if blocked {
            if self.pending_count() != 0 {
                return Ok(None);
            }
            self.release();
        }
        let want = if blocked {
            self.trace
                .mark(self.task.id, Step::Blocked, format_args!("inflight=0"));
            false
        } else {
            // 兴趣只跟随缺片需求，其他连接领取或归还 Block 不改变协议状态。
            self.piece.is_some()
                || self
                    .task
                    .interested(&self.remote, &mut self.resource_recheck)
        };
        if self.interested != want {
            self.control(frame(if want { 2 } else { 3 }, &[])).await?;
            self.status.interest(want);
            self.interested = want;
            if want {
                self.trace.mark(
                    self.task.id,
                    Step::Interested,
                    format_args!("choked={}", self.choked),
                );
            }
        }
        if !want {
            return Ok(None);
        }
        if self.piece.is_none() {
            let scope = if self.choked {
                let Some(scope) = self.fast.as_ref().and_then(|f| f.scope()) else {
                    return Ok(None);
                };
                scope
            } else {
                super::fast::Scope::All
            };
            let Some(piece) = self.task.claim_in(&self.remote, self.peer_id, scope) else {
                return Ok(None);
            };
            self.status.running(crate::network::PeerOperation::Download);
            self.trace.mark(
                self.task.id,
                Step::Claim,
                format_args!("piece={} fast={}", piece.index, self.choked),
            );
            self.piece = Some(piece);
        }
        let Some(block) = self.piece.as_ref().and_then(|p| p.planned()) else {
            return Ok(None);
        };
        if self.choked && !self.fast.as_ref().is_some_and(|f| f.permits(block.index)) {
            self.release();
            return Ok(None);
        }
        let meta = self.task.torrent();
        if self.task.torrent().file_tree().is_some()
            && let Some(query) = self.proof.needed(meta, block)?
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
        Ok(Some(block))
    }

    /// 先归还当前 Block 和窗口，再限时通知对端。
    async fn cancel(&mut self) -> Result<()> {
        self.cancel_requests(true).await
    }
    async fn cancel_requests(&mut self, notify: bool) -> Result<()> {
        let mut frames = Vec::new();
        self.proof = Default::default();
        if let Some((query, _)) = self.asking.take() {
            self.cancelled.proof = Some(query);
        }
        if let Some(block) = self.pending() {
            self.cancelled.block = Some(block);
            if notify {
                frames.extend(block.header(8));
            }
        }
        self.release();
        if self.parked {
            self.uploads.cancel(None);
            if self.interested {
                self.status.interest(false);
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
        self.progress.choke(false);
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
        // 请求按发出时间计时，控制帧不会延长期限。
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
        let read = reader.read(task.torrent(), idle);
        tokio::pin!(read, expired);
        let mut trailing = None;
        let mut recover_until = Instant::now();
        loop {
            if self.gate.changed() {
                let paused = self.gate.next().await?;
                self.gate_changed(paused).await?;
            }
            let plan = self.plan().await?;
            let waiting = plan.is_none();
            // 错误退避优先，资源变化不得缩短协议错误的等待时间。
            let delayed = task
                .delayed(self.peer_id)
                .or_else(|| self.resource_recheck.map(|(at, _)| at));
            if let Some(prefix) = trailing {
                if self.pending_count() != 0 {
                    return Ok(Event::InvalidPrefix(prefix));
                }
                if waiting {
                    return Err(BtError::Wire);
                }
            }
            let channel = self.link.main.clone();
            let disk = self.config.disk;
            let deadline = self.clock.deadline(idle);
            let progress = self.progress;
            let request_limit = self.request_budget();
            let reserve = async {
                let Some(plan) = plan else {
                    return std::future::pending().await;
                };
                let _waiting = progress.local_wait();
                let lease = channel.bind(task.h.download_ready(task.id).await?)?;
                let b = plan;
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
                // 保留原等待位置和截止时间，超过一秒只记录一次。
                let window = lease.reserve(disk, span, deadline);
                tokio::pin!(window);
                let window = tokio::select! {
                    biased;
                    result = &mut window => result?,
                    _ = sleep(Duration::from_secs(1)) => {
                        self.trace.mark(task.id,Step::WindowWait,format_args!("piece={} offset={}",b.index,b.begin));
                        window.await?
                    }
                };
                Ok(Prepared::Request(b, window))
            };
            // 申请本地窗口时不计对端超时，同一连接只有一个正文或证明请求在途。
            let until = self
                .piece
                .as_ref()
                .and_then(|p| p.stall_deadline(request_limit))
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
                        crate::diagnostics::bt(self.task.id,"piece_timeout",true,format_args!("conn={} piece={} inflight={} elapsed_ms={}",self.trace.conn,p.index,self.pending_count(),p.started_at.elapsed().as_millis()));
                        super::bt_log!("piece.timeout task={} piece={} pending={} elapsed_ms={}",
                            self.task.id.1, p.index, self.pending_count(), p.started_at.elapsed().as_millis());
                    }
                    // 反向上传可能持有写锁。先归还唯一的领取凭证，迟到响应仍按帧排空。
                    let keep = matches!(self.clock,Clock::Managed(_)) && task.h.network().task_scoped();
                    if keep { self.stalled(); }
                    self.cancel_requests(self.uploads.last_pending().is_none()).await?;
                    if !keep {return Err(BtError::Timeout);}
                    continue;
                }
                _ = sleep_until(ping),if keep_alive && !self.parked=>{
                    keep_alive=false;
                    self.control(vec![0;4]).await?;
                }
                _ = upload_stopped => self.publish(false).await?,
                _ = sleep_until(recover_until), if trailing.is_some() => return Err(BtError::Timeout),
                result = &mut read, if trailing.is_none() => {
                    self.trace.wire = WireStage::Decode;
                    // 上一块的尾部噪声可能先于下一次发包到达。仅在已有计划时等待该请求发出。
                    if let Ok(Event::InvalidPrefix(prefix)) = result {
                        if !waiting && self.pending_count() == 0 {
                            trailing = Some(prefix);
                            recover_until = Instant::now() + Duration::from_secs(1);
                            continue;
                        }
                    }
                    return result;
                },
                _ = &mut expired, if matches!(self.clock,Clock::Fixed(_)) && (waiting || until.is_some()) => {
                    self.cancel().await?;
                    return Err(BtError::Timeout);
                }
                _ = async{if let Some(at)=delayed{sleep_until(at).await}}, if delayed.is_some()=>{
                    self.resource_recheck = None;
                },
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
                    self.piece_mut()?.sent(block, Some(window));
                    self.trace.mark(task.id,Step::Request,format_args!("piece={} offset={}",block.index,block.begin));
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
        self.progress.choke(false);
        self.link.main = up;
        self.link.direction = Upload;
        if self.interested {
            self.control(frame(3, &[])).await?;
            self.status.interest(false);
            self.interested = false;
        }
        Ok(true)
    }

    /// 对端可能已在发回被撤销的块，只允许排空已知的那一段。
    async fn discard(&self, reader: &mut Reader, n: usize) -> Result<bool> {
        tokio::select! {
            biased;
            _=self.link.main.cancelled()=>Err(BtError::Cancelled),
            _=async { if let Some(at) = self.piece.as_ref().and_then(|p| p.stall_deadline(self.request_budget())) {
                sleep_until(at).await;
            } else { std::future::pending::<()>().await; } }=>Err(BtError::Timeout),
            r=timeout(Duration::from_secs(2),reader.discard(n))=>{r.map_err(|_|BtError::Cancelled)??;Ok(false)}
        }
    }

    async fn recover_piece(&mut self, reader: &mut Reader, prefix: [u8; 4]) -> Result<Block> {
        let deadline = self
            .piece
            .as_ref()
            .and_then(|p| p.stall_deadline(self.request_budget()))
            .ok_or(BtError::Wire)?;
        let until = deadline.min(Instant::now() + Duration::from_secs(1));
        let (block, skipped) = tokio::select! {
            biased;
            _=self.link.main.cancelled()=>return Err(BtError::Cancelled),
            _=sleep_until(until)=>return Err(BtError::Timeout),
            result=reader.recover_piece(prefix, |b| self.pending()==Some(b))=>result?,
        };
        if self.gate.changed() {
            return Err(BtError::Cancelled);
        }
        self.trace.mark(
            self.task.id,
            Step::FrameRecovered,
            format_args!(
                "piece={} offset={} bytes={}",
                block.index, block.begin, skipped
            ),
        );
        Ok(block)
    }

    async fn receive(&mut self, block: Block, reader: &mut Reader) -> Result<bool> {
        if self.pending() != Some(block) {
            if !self.cancelled.take(block) {
                if reader.fast {
                    return Err(BtError::Wire);
                }
                self.trace.wire = WireStage::UnmatchedBlock;
                reader.skip_invalid()?;
                self.trace.mark(
                    self.task.id,
                    Step::BlockSkipped,
                    format_args!(
                        "piece={} offset={} bytes={}",
                        block.index, block.begin, block.length
                    ),
                );
            }
            return self.discard(reader, block.length as usize).await;
        };
        let (response, mut window) = self.piece_mut()?.response()?;
        let lease = window.owner().clone();
        let mut left = block.length as usize;
        let result = self.read_body(reader, &mut window, &mut left).await;
        let (data, remote_wait) = match result {
            Ok(data) => data,
            Err(BtError::Cancelled | BtError::Kernel(Error::Stale)) if self.gate.changed() => {
                // 读到半帧时暂停，先释放全部请求和片，再跳过该帧剩余字节。
                drop(window);
                drop(lease);
                let paused = self.gate.next().await?;
                self.gate_changed(paused).await?;
                if left > 0 {
                    self.cancelled.take(block);
                    return self.discard(reader, left).await;
                }
                return Ok(false);
            }
            Err(BtError::Timeout)
                if matches!(self.clock, Clock::Managed(_))
                    && self.task.h.network().task_scoped() =>
            {
                drop(window);
                drop(lease);
                self.stalled();
                self.cancel().await?;
                self.cancelled.take(block);
                return self.discard(reader, left).await;
            }
            Err(e) => return Err(e),
        };
        if let Some(t) = self.adaptive() {
            t.lock().unwrap().success(response + remote_wait);
        }
        self.status.delivered();
        reader.skipped = 0;
        self.trace.mark(
            self.task.id,
            Step::Received,
            format_args!(
                "piece={} offset={} bytes={} response_ms={}",
                block.index,
                block.begin,
                block.length,
                response.as_millis()
            ),
        );
        // 本地排队和写盘不参与远端超时。阻塞作业结束前仍持有请求窗口及领取凭证。
        {
            let _local = self.progress.local_wait();
            self.piece
                .as_ref()
                .ok_or(BtError::Wire)?
                .write_block(&self.task, window, data)
                .await?;
        }
        let last = self.piece_mut()?.written()?;
        if !last {
            self.release();
            return Ok(false);
        }
        let unit = self.piece.as_ref().ok_or(BtError::Wire)?.unit()?;
        self.commit(lease, unit, true).await
    }

    async fn read_body(
        &self,
        reader: &mut Reader,
        window: &mut RequestLease,
        left: &mut usize,
    ) -> Result<(Vec<u8>, Duration)> {
        let mut buf = vec![0u8; *left];
        // 累计远端等待读取的时间，防止缓慢发送单字节一直占用请求窗口。
        let budget =
            self.config
                .idle_timeout
                .min(self.adaptive().map_or(Duration::from_secs(60), |t| {
                    t.lock().unwrap().budget(super::adaptive::Operation::Read)
                }));
        let mut remaining = budget;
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
            let _local = self.progress.local_wait();
            let result = window
                .bt_transfer(*left, |grant| {
                    let at = buf.len() - *left;
                    reader.input.try_read(&mut buf[at..at + grant])
                })
                .await;
            match result {
                Ok(0) => return Err(BtError::Io(io::ErrorKind::UnexpectedEof)),
                Ok(n) => {
                    *left -= n;
                    self.progress.record();
                }
                Err(_) if window.owner().is_cancelled() => return Err(BtError::Cancelled),
                Err(e) if e.kind() == io::ErrorKind::WouldBlock => {}
                Err(e) => return Err(e.into()),
            }
        }
        Ok((buf, budget - remaining))
    }

    async fn commit(&mut self, lease: Lease, unit: Unit, downloaded: bool) -> Result<bool> {
        let piece = self.piece.take().ok_or(BtError::Wire)?;
        self.proof = Default::default();
        let verifying = self.progress.local_wait();
        let task = self.task.clone();
        let job = piece.clone();
        // 连接 future 被丢弃后，已经收齐的整片仍由任务级租约完成。
        let mut lease = lease;
        lease.run.detach_bt_writer();
        // 先发布 HAVE 再结束下载。会话被撤销时发送端自动释放，后台仍能结束任务。
        let (ready, wait_ready) = tokio::sync::oneshot::channel();
        let (published, wait_publish) = tokio::sync::oneshot::channel::<()>();
        let worker = tokio::spawn(async move {
            let finished = job.commit(&task, &lease, unit, downloaded).await?;
            let _ = ready.send(finished);
            if finished {
                let _ = wait_publish.await;
                task.finish_download(Some(&lease)).await?;
            }
            Ok::<_, BtError>(())
        });
        let finished = match wait_ready.await {
            Ok(v) => v,
            Err(_) => {
                worker.await.map_err(|_| Error::Storage)??;
                return Err(Error::Storage.into());
            }
        };
        drop(verifying);
        self.status.idle(self.choked);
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
                format_args!("conn={} piece={}", self.trace.conn, piece.index),
            );
            super::bt_log!(
                "peer.verified task={} conn={:?} piece={} cross_file={}",
                self.task.id.1,
                self.link.main.connection(),
                piece.index,
                piece.is_cross_file()
            );
        }

        let publication = self.publish(false).await;
        drop(published);
        worker.await.map_err(|_| Error::Storage)??;
        if finished {
            // 完成会撤销下载授权。已有上传通道或原位改为上传的通道可继续使用。

            publication?;
            return Ok(!self.promote().await?);
        }
        publication?;
        Ok(false)
    }

    fn log_availability(&mut self) {
        if self.trace.first(Step::Availability) {
            self.trace.emit(
                self.task.id,
                Step::Availability,
                format_args!(
                    "pieces={} total={}",
                    self.remote.count(),
                    self.task.torrent().hashes.len()
                ),
            );
        }
    }

    async fn drive(&mut self, reader: &mut Reader, resumed: bool) -> Result<()> {
        if reader.fast && !resumed {
            self.publish(true).await?;
        }
        if self.extensions.is_some() {
            self.control(extension::hello_with_holepunch(
                Some(self.task.torrent().info.len()),
                self.pex.as_ref().and_then(pex::Channel::settings),
                self.pex.as_ref().is_some_and(pex::Channel::can_punch),
            ))
            .await?;
        }
        if !reader.fast || resumed {
            self.publish(!resumed).await?;
        }
        if let Some(i) = self.fast.as_ref().and_then(|f| f.first()) {
            self.trace.mark(
                self.task.id,
                Step::AllowedFast,
                format_args!(
                    "piece={i} premetadata=true available={} wanted={}",
                    self.remote.has(i),
                    self.task.wanted_piece(i)
                ),
            );
        }
        loop {
            self.trace.wire = WireStage::Plan;
            let event = self.next(reader).await?;
            self.trace.wire = match &event {
                Event::Extended(0, _) => WireStage::ExtHandshake,
                Event::Extended(super::extension::PEX, _) => WireStage::Pex,
                Event::Extended(_, _) => WireStage::Extension,
                Event::Request(_) => WireStage::UploadRequest,
                Event::Piece(_) => WireStage::Piece,
                Event::Reject(_) => WireStage::Reject,
                Event::HashResponse(..) => WireStage::Proof,
                _ => WireStage::Control,
            };
            match event {
                Event::Eof if self.pending_count() != 0 || self.asking.is_some() => {
                    return Err(BtError::Io(io::ErrorKind::UnexpectedEof));
                }
                Event::Eof => return Ok(()),
                Event::KeepAlive => {}
                Event::Extended(id, body) => match self.extended(id, &body).await {
                    Err(BtError::Wire)
                        if self.extensions.is_some()
                            && matches!(id, extension::LOCAL | extension::HOLEPUNCH) =>
                    {
                        reader.skip_invalid()?;
                        self.trace.mark(
                            self.task.id,
                            Step::ExtensionSkipped,
                            format_args!("extension={id} bytes={}", body.len()),
                        );
                    }
                    result => result?,
                },
                Event::Choke(stop) => {
                    self.choked = stop;
                    if self.piece.is_none() {
                        self.status.idle(stop);
                    }
                    let inflight = self.pending_count();
                    self.trace.mark(
                        self.task.id,
                        if stop { Step::Choke } else { Step::Unchoke },
                        format_args!("inflight={inflight}"),
                    );
                    // BEP 6 的 Choke 不撤销已发请求。仅归还尚未发送且不再允许的块。
                    if let (true, Some(fast)) = (stop, &self.fast) {
                        if self.pending().is_none()
                            && self.piece.as_ref().is_some_and(|p| !fast.permits(p.index))
                        {
                            self.cancel_requests(false).await?;
                        }
                    } else if stop {
                        // file_tree 对端可能继续返回 Piece / Reject，仅保留迟到响应的描述符。
                        self.cancel_requests(self.task.torrent().file_tree().is_none())
                            .await?;
                    }
                    if !self.parked
                        && self.link.direction == Download
                        && matches!(self.clock, Clock::Managed(_))
                    {
                        if stop || self.progress.waiting_unchoke() {
                            self.progress.choke(stop);
                        }
                    }
                }
                Event::Interested(want) => {
                    self.peer_interested = want;
                    if !want {
                        self.uploads.cancel(None);
                    }
                    self.publish(false).await?;
                }
                Event::AllowedFast(i) => {
                    if self.fast.as_mut().ok_or(BtError::Wire)?.allow(i) {
                        self.trace.emit(
                            self.task.id,
                            Step::AllowedFast,
                            format_args!(
                                "piece={i} available={} wanted={}",
                                self.remote.has(i),
                                self.task.wanted_piece(i)
                            ),
                        );
                    }
                }
                event @ (Event::Bitfield(_) | Event::HaveAll | Event::HaveNone) => {
                    let count = self.task.torrent().hashes.len();
                    let bits = match event {
                        Event::Bitfield(bits) => bits,
                        Event::HaveAll => Bits::all(count),
                        _ => Bits::new(count),
                    };
                    self.task.announce(&bits, self.peer_id, None);
                    self.resource_recheck = None;
                    self.remote = bits;
                    self.log_availability();
                }
                Event::Have(i) => {
                    self.remote.set(i);
                    if self.task.announce(&self.remote, self.peer_id, Some(i)) {
                        self.resource_recheck = None;
                    }
                    self.log_availability();
                }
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
                    self.proof.accept(query, nodes)?;
                    if self.choked
                        && !self
                            .piece
                            .as_ref()
                            .is_some_and(|p| self.fast.as_ref().is_some_and(|f| f.permits(p.index)))
                    {
                        self.release();
                    }
                }
                Event::Reject(block) => {
                    if self.pending() != Some(block) {
                        if !self.cancelled.take(block) {
                            if reader.fast {
                                return Err(BtError::Wire);
                            }
                            reader.skip_invalid()?;
                        } else if self.fast.is_none()
                            && self.choked
                            && self.task.torrent().file_tree().is_some()
                        {
                            self.remote.clear(block.index);
                        }
                        continue;
                    };
                    self.trace.mark(
                        self.task.id,
                        Step::Reject,
                        format_args!("piece={} offset={}", block.index, block.begin),
                    );
                    if let Some(fast) = &mut self.fast {
                        if self.choked && fast.permits(block.index) {
                            fast.reject(block.index);
                        } else if !self.choked {
                            self.backoff();
                        }
                    } else {
                        self.backoff();
                        self.remote.clear(block.index);
                    }
                    self.release();
                }
                Event::Request(b) if self.parked => {
                    if reader.fast {
                        self.control(b.header(16)).await?;
                    }
                }
                Event::Request(b) => {
                    if self.peer_choked || !self.peer_interested || !self.task.shareable(b.index) {
                        if reader.fast || self.task.torrent().file_tree().is_some() {
                            self.control(b.header(16)).await?;
                            continue;
                        }
                        return Err(BtError::Wire);
                    }
                    let channel = self.link.upload().ok_or(BtError::Wire)?;
                    if !self
                        .uploads
                        .push(b, channel, self.gate.clone(), reader.fast)?
                        && reader.fast
                    {
                        self.control(b.header(16)).await?;
                    }
                }
                Event::Cancel(b) => self.uploads.cancel(Some(b)),
                Event::InvalidPrefix(prefix) => {
                    self.trace.wire = WireStage::Decode;
                    let b = self.recover_piece(reader, prefix).await?;
                    if self.receive(b, reader).await? {
                        return Ok(());
                    }
                }
                Event::Piece(b) => {
                    if self.receive(b, reader).await? {
                        return Ok(());
                    }
                }
            }
        }
    }
}
