//! 一个连接上交替处理 Peer Wire 消息与选片通知。正文读写可双向推进，控制帧与上传帧串行发送。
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
use std::io;
use tokio::{
    sync::{mpsc, watch},
    time::{Instant, sleep, sleep_until, timeout},
};

struct Pending {
    block: Block,
    window: RequestLease,
    deadline: Instant,
}

enum Prepared {
    Request(Block, RequestLease),
    Sealed(Lease, Unit),
}

struct Session<'a> {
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
    pending: Option<Pending>,
}

pub(super) async fn run(
    task: &Task,
    config: Config,
    socket: crate::network::direct::Stream,
    link: Link,
    negotiated: Negotiated,
    deadline: Instant,
) -> Result<()> {
    let pex = pex::Channel::attach(task, &config, &link, &socket, &negotiated);
    let sender = pex
        .as_ref()
        .filter(|_| negotiated.extended)
        .map(pex::Channel::sender);
    let utp = socket.utp();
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
        pending: None,
    };
    super::bt_log!(
        "peer.connected task={} swarm={swarm:?} utp={} mse={}",
        task.id.1,
        utp.is_some(),
        mode != Mode::Plain
    );
    let result = tokio::select! {
        res = session.drive(&mut reader, deadline) => res,
        res = pex::serve(sender,writer.clone())=>res,
        res = upload::serve(task, config, swarm, rx, writer.clone(), deadline) => res,
        res = proof_upload::serve(task, source, config, proof_rx, writer, deadline), if swarm == Swarm::V2 => res,
    };
    super::bt_log!(
        "peer.closed task={} interested={} choked={} requested={} result={result:?}",
        task.id.1,
        session.interested,
        session.choked,
        session.requested
    );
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
            res=tokio::time::timeout(config.idle_timeout,stream.close())=>res.map_err(|_|BtError::Timeout)??,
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
        self.send(data, None).await
    }

    async fn send(&self, data: Vec<u8>, request: Option<&RequestLease>) -> Result<()> {
        let stopped = async {
            self.link.main.cancelled().await;
            // 最后一片可能在发送 HAVE 期间由别的连接提交。上传仍可用时应保留完整控制帧。
            if request.is_none()
                && let Some(up) = &self.link.up
            {
                up.cancelled().await;
            }
        };
        let write = self.writer.control(&data, request);
        tokio::select! {
            biased;
            _ = stopped => Err(BtError::Cancelled),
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
        let entries = self.task.publications(self.published);
        if self.link.upload().is_none() && (!entries.is_empty() || self.published > 0) {
            // 暂停可能先唤醒反向上传的撤销分支。主通道已失效时不能再申请上传。
            let state = self.task.h.snapshot(self.task.id).await?;
            if state.paused_or_deleting() || self.link.main.is_cancelled() {
                return Err(BtError::Cancelled);
            }
            if matches!(state.task.share, Share::Available | Share::Serving) {
                let attached = self
                    .task
                    .h
                    .channel(self.link.source, Upload)
                    .await
                    .and_then(|up| {
                        up.join_download(&self.link.main)?;
                        Ok(up)
                    });
                // 上传额度不足时保持 choke。后续对端可在独立的上传连接中获取已完成内容。
                match attached {
                    Ok(up) => self.link.up = Some(up),
                    Err(NetworkError::Control(Error::Paused)) => return Err(BtError::Cancelled),
                    Err(_) if self.link.main.is_cancelled() => return Err(BtError::Cancelled),
                    Err(NetworkError::Capacity | NetworkError::Control(Error::SharingStopped)) => {}
                    Err(e) => return Err(e.into()),
                }
            }
        }
        if initial {
            let mut local = Bits::new(self.task.torrent().hashes.len());
            if self.link.upload().is_some() {
                for &i in &entries {
                    local.set(i);
                }
                self.published = entries.len();
            }
            self.control(local.frame()).await?;
        } else if self.link.upload().is_some() {
            for index in entries {
                self.control(frame(4, &index.to_be_bytes())).await?;
                self.published += 1;
            }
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

    async fn plan(&mut self) -> Result<Option<Block>> {
        if self.link.direction != Download || self.pending.is_some() || self.asking.is_some() {
            return Ok(None);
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
            self.asking = Some((query, Instant::now() + self.config.idle_timeout));
            return Ok(None);
        }
        Ok(Some(block))
    }

    async fn cancel(&mut self) -> Result<()> {
        if let Some(pending) = self.pending.take() {
            self.control(pending.block.header(8)).await?;
        }
        self.piece = None;
        Ok(())
    }

    // 等待名额或窗口时仍接收 choke 与对端上传请求，不丢弃任何已读取的半帧。
    async fn next(&mut self, reader: &mut Reader, deadline: Instant) -> Result<Event> {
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
        let read = reader.read(task.torrent());
        tokio::pin!(read, expired);
        loop {
            let block = self.plan().await?;
            let channel = self.link.main.clone();
            let disk = self.config.disk;
            let reserve = async {
                let Some(b) = block else {
                    return std::future::pending().await;
                };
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
            let until = self
                .pending
                .as_ref()
                .map_or(deadline, |p| p.deadline)
                .min(self.asking.map_or(deadline, |(_, until)| until));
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
                _ = sleep_until(until) => {
                    // 反向上传可能仍持有写锁。超时即将关闭连接时，不能再等半帧写完才收回下载窗口。
                    if self.uploads.last_pending().is_none() {
                        self.cancel().await?;
                    }
                    return Err(BtError::Timeout);
                }
                _ = upload_stopped => self.publish(false).await?,
                result = &mut read => return result,
                _ = &mut expired => {
                    self.cancel().await?;
                    return Err(BtError::Timeout);
                }
                _ = self.changes.changed() => self.publish(false).await?,
                _ = self.availability.changed() => self.publish(false).await?,
                prepared = reserve => {
                    let (block, window) = match prepared {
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
                    match self.send(block.header(6), Some(&window)).await {
                        Err(BtError::Kernel(Error::Blocked)) => continue,
                        other => other?,
                    }
                    if !self.requested {
                        self.requested = true;
                        super::bt_log!("peer.first_request task={} piece={}", self.task.id.1, block.index);
                    }
                    self.pending = Some(Pending {
                        block,
                        window,
                        deadline: deadline.min(Instant::now() + self.config.idle_timeout),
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

    async fn receive(&mut self, block: Block, reader: &mut Reader) -> Result<bool> {
        let Some(mut pending) = self.pending.take() else {
            return Err(BtError::Wire);
        };
        if pending.block != block {
            return Err(BtError::Wire);
        }
        let lease = pending.window.owner().clone();
        let mut buf = vec![0; block.length as usize];
        let mut pos = 0;
        while pos < buf.len() {
            tokio::select! {
                _ = lease.cancelled() => return Err(BtError::Cancelled),
                res = timeout(self.config.idle_timeout, reader.input.readable()) => res.map_err(|_| BtError::Timeout)??,
            }
            match pending
                .window
                .transfer(buf.len() - pos, |grant| {
                    reader.input.try_read(&mut buf[pos..pos + grant])
                })
                .await
            {
                Ok(0) => return Err(BtError::Io(io::ErrorKind::UnexpectedEof)),
                Ok(n) => pos += n,
                Err(e) if e.kind() == io::ErrorKind::WouldBlock => continue,
                Err(e) => return Err(e.into()),
            }
        }
        let piece = self.piece.as_mut().ok_or(BtError::Wire)?;
        let last =
            block.range(self.task.torrent())?.end == self.task.torrent().span(block.index)?.end;
        piece.proof.received(block, &buf, last)?;
        piece.received(&buf);
        self.task.h.write(pending.window, buf).await?;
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

    async fn drive(&mut self, reader: &mut Reader, deadline: Instant) -> Result<()> {
        if self.extensions.is_some() {
            self.control(extension::hello(
                Some(self.task.torrent().info.len()),
                self.pex.as_ref().and_then(pex::Channel::settings),
            ))
            .await?;
        }
        self.publish(true).await?;
        loop {
            match self.next(reader, deadline).await? {
                Event::Eof if self.pending.is_some() || self.asking.is_some() => {
                    return Err(BtError::Io(io::ErrorKind::UnexpectedEof));
                }
                Event::Eof => return Ok(()),
                Event::KeepAlive => {}
                Event::Extended(id, body) => {
                    let serving = !self.blocked(Upload)
                        && self.link.upload().is_some_and(|c| !c.is_cancelled());
                    let ext = self.extensions.as_mut().ok_or(BtError::Wire)?;
                    match id {
                        0 => {
                            ext.update(
                                &body,
                                self.pex.as_ref().and_then(pex::Channel::settings).is_some(),
                            )?;
                            if let Some(channel) = &self.pex {
                                channel.negotiate(ext);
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
                            || (self.asking.is_none() && self.pending.is_none()))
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
                Event::HashRequest(query) => {
                    let queued = !self.blocked(Upload)
                        && self.link.upload().is_some_and(|channel| {
                            self.proofs
                                .try_send(proof_upload::Job {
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
                    if self.pending.take().map(|p| p.block) != Some(block) {
                        return Err(BtError::Wire);
                    }
                    self.piece = None;
                    self.remote.clear(block.index);
                }
                Event::Request(b) => {
                    if self.peer_choked || !self.peer_interested || !self.task.shareable(b.index) {
                        if self.swarm == Swarm::V2 {
                            self.control(b.header(16)).await?;
                            continue;
                        }
                        return Err(BtError::Wire);
                    }
                    let channel = self.link.upload().ok_or(BtError::Wire)?;
                    self.uploads.push(b, channel)?;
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
