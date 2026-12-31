//! 每个连接的下载阶段独立推进。对端排队不占线程或正文名额，传输期间仍可响应反向请求。
mod control;
use super::{
    BLOCK_SIZE, Config,
    Ed2kError::{self, Cancelled, Timeout, Wire},
    IdentState, PeerState, Result, Task,
    block::{self, Pending},
    hello::{self, Capabilities},
    ident::Exchange,
    task::{Part, Peer},
    upload,
    wire::*,
};
use crate::{
    Direction::{Download, Upload},
    Error, Share,
    controller::Lease,
    network::direct::{Link, Writer, cipher::Input},
    storage::{Evidence, Unit},
    transfer::RequestLease,
};
use std::{io, ops::Range, sync::Arc};
use tokio::{
    sync::watch,
    time::{Instant, sleep_until},
};

#[derive(Clone, Copy, PartialEq, Eq)]
enum Stage {
    Serving,
    Name,
    Status,
    Hashes,
    Queue,
    Active,
}

struct Work {
    part: Arc<Part>,      // 只独占已领取的 Block，最后一块负责整片校验
    lease: Option<Lease>, // 一片共用本轮下载名额和写句柄，排队时不占用
    inherited: Vec<Range<u64>>,
    planned: Option<Range<u64>>,
    pending: Vec<Pending>, // 当前连接独有，断线直接释放窗口和解码缓存
}

enum Prepared {
    New(RequestLease),
    Verify(Lease),
}

struct Session<'a> {
    task: &'a Task,
    peer: Peer,
    config: Config,
    caps: Capabilities,
    ident: Option<Exchange>,
    link: Link,
    writer: Writer,
    uploads: upload::Queue,
    uploading: watch::Receiver<bool>,
    stage: Stage,
    remote: Vec<bool>,
    work: Option<Work>,
    cursor: usize,
    changes: watch::Receiver<()>,
    availability: watch::Receiver<()>,
    budget: super::timing::Budget<'a>,
    phase_end: Instant,
    reask: Option<Instant>, // 只由实际发出的排队请求推进，对端排名更新不续期
}

pub(super) async fn run(
    task: &Task,
    config: Config,
    (socket, first): (super::obfuscation::Socket, Option<Frame>),
    caps: Capabilities,
    link: Link,
    peer: Peer,
    budget: super::timing::Budget<'_>,
) -> Result<()> {
    let upload_end = budget.session.is_none().then_some(budget.deadline);
    let (mut input, writer) = socket.into_split(task.h.bandwidth(), config.idle_timeout);
    let (uploads, rx) = upload::Queue::new();
    let (busy, uploading) = watch::channel(false);
    let mut session = Session {
        task,
        config,
        peer,
        caps,
        ident: None,
        link,
        writer: writer.clone(),
        uploads,
        uploading,
        stage: Stage::Serving,
        remote: vec![false; task.file.parts()],
        work: None,
        cursor: 0,
        changes: task.changes(),
        availability: task.h.bandwidth().availability(),
        budget,
        phase_end: Instant::now() + config.idle_timeout,
        reask: None,
    };
    let result = tokio::select! {
        result = session.drive(&mut input, first) => result,
        result = upload::serve(task, config, writer, rx, busy, upload_end) => result,
    };
    if let Err(reason) = result
        && reason != Cancelled
        && let Some(work) = &session.work
    {
        crate::ed2k::diagnostics::record(
            Some(task.id()),
            "interrupted",
            true,
            format_args!(
                "source={} piece={} inflight={} reason={reason:?}",
                session.peer.source.serial(),
                work.part.index,
                work.pending.len()
            ),
        );
    }
    result
}

impl Session<'_> {
    fn blocked(&self, direction: crate::Direction) -> bool {
        self.writer.budget.blocked(
            crate::bandwidth::Flow(self.task.id, crate::Protocol::Ed2k, direction),
            self.link.source.peer().map(|p| p.id),
        )
    }

    async fn send(&self, op: Op, data: &[u8]) -> Result<()> {
        tokio::select! {
            biased;
            _ = self.link.main.cancelled() => Err(Cancelled),
            result = message(&self.writer,op,data) => result,
        }
    }

    fn plan(&mut self) -> Result<Option<Range<u64>>> {
        // App 调度每个 Peer 串行领取，底层显式会话仍支持三条乱序响应。
        let scheduled = self.budget.timing.is_some();
        let depth = if scheduled { 1 } else { 3 };
        if self.stage != Stage::Active
            || self.work.as_ref().is_some_and(|w| w.pending.len() >= depth)
        {
            return Ok(None);
        }
        if self.blocked(Download) {
            if self.work.as_ref().is_some_and(|w| w.pending.is_empty()) {
                self.work = None;
            }
            return Ok(None);
        }
        let limit =
            self.task
                .h
                .max_request_bytes()
                .min(if scheduled { 64 * 1024 } else { BLOCK_SIZE }) as u64;
        if let Some(work) = self.work.as_mut() {
            if work.planned.is_none() {
                work.planned = work
                    .part
                    .reserve(limit, self.task.file.span(work.part.index).end)?;
            }
            if work.planned.is_some() || !work.pending.is_empty() {
                return Ok(work.planned.clone());
            }
            self.work = None;
        }
        let Some((part, block)) =
            self.task
                .claim(&self.remote, &mut self.cursor, self.peer.source, limit)
        else {
            return if self.task.needed(&self.remote) {
                Ok(None)
            } else {
                Err(Ed2kError::Unavailable)
            };
        };
        self.peer.set(PeerState::Transferring(part.index as u16));
        let span = self.task.file.span(part.index);
        let inherited = part.inherited(span)?;
        if !inherited.is_empty() {
            let bytes: u64 = inherited.iter().map(|r| r.end - r.start).sum();
            crate::ed2k::diagnostics::record(
                Some(self.task.id()),
                "resume",
                false,
                format_args!(
                    "source={} piece={} inherited_bytes={bytes}",
                    self.peer.source.serial(),
                    part.index
                ),
            );
        }
        self.work = Some(Work {
            inherited,
            planned: Some(block.clone()),
            pending: Vec::new(),
            part: Arc::new(part),
            lease: None,
        });
        Ok(Some(block))
    }

    async fn issue(&mut self, prepared: Prepared) -> Result<bool> {
        let window = match prepared {
            Prepared::Verify(lease) => return self.commit(lease).await,
            Prepared::New(window) => window,
        };
        let (op, data) = block::request(self.task.file.hash, &window.interval());
        let frame = packet(op, &data, 0);
        let write = self.writer.control(&frame, Some(&window));
        tokio::select! {
            biased;
            _ = self.link.main.cancelled() => return Err(Cancelled),
            res = write => match res {
                Err(Ed2kError::Kernel(Error::Blocked)) => return Ok(false),
                other => other?,
            }
        }
        let work = self.work.as_mut().ok_or(Wire)?;
        work.planned = None;
        work.lease = Some(window.owner().clone());
        work.pending.push(Pending::new(window));
        self.budget.renew();
        self.phase_end = Instant::now() + self.budget.idle(self.config.idle_timeout);
        Ok(false)
    }

    async fn receive(&mut self, frame: Frame, input: &mut Input) -> Result<bool> {
        let work = self.work.as_mut().ok_or(Wire)?;
        let start = frame
            .file(self.task.file.hash)?
            .offset(matches!(frame.op, SEND64 | ZPART64))?;
        let index = work
            .pending
            .iter()
            .position(|p| p.window.interval().contains(&start))
            .ok_or(Wire)?;
        let pending = &mut work.pending[index];
        let read = pending.read(
            &frame,
            input,
            self.task.file,
            self.caps.compression,
            self.caps.large,
            self.budget.idle(self.config.idle_timeout),
        );
        let done = tokio::select! {
            biased;
            _ = self.link.main.cancelled() => return Err(Cancelled),
            res = read => res?,
        };
        self.budget.renew();
        self.phase_end = Instant::now() + self.budget.idle(self.config.idle_timeout);
        if !done {
            pending.window.extend_until(self.budget.deadline);
            return Ok(false);
        }
        let Pending {
            window, data, sent, ..
        } = work.pending.remove(index);
        if let Some(timing) = self.budget.timing.as_mut() {
            timing.received(sent.elapsed());
        }
        let lease = window.owner().clone();
        let bytes = data.len();
        // 同一 Block 可能被拆成多个帧，压缩块还要等 zlib 校验结束。写入成功才允许下一个 Peer 继承。
        let (window, _) = self
            .task
            .h
            .write_chunk(window, data, bytes, work.part.clone())
            .await?;
        let last = work.part.written(window.interval())?;
        drop(window);
        if !last {
            return Ok(false);
        }
        self.commit(lease).await
    }

    async fn commit(&mut self, lease: Lease) -> Result<bool> {
        let mut work = self.work.take().ok_or(Wire)?;
        let unit = Unit {
            range: self.task.file.span(work.part.index),
            evidence: Evidence::Ed2k {
                part: work.part.expected,
            },
        };
        match self
            .task
            .h
            .verify_holding(&lease, unit, work.part.clone())
            .await
        {
            Ok(()) => {}
            Err(Error::NotVerified) => {
                crate::ed2k::diagnostics::record(
                    Some(self.task.id()),
                    "verify_failed",
                    true,
                    format_args!(
                        "source={} piece={} retry_inherited={}",
                        self.peer.source.serial(),
                        work.part.index,
                        !work.inherited.is_empty()
                    ),
                );
                let span = self.task.file.span(work.part.index);
                if let Some(disk) = &lease.run.managed {
                    let invalid = if work.inherited.is_empty() {
                        std::slice::from_ref(&span)
                    } else {
                        &work.inherited
                    };
                    disk.invalidate_written(invalid)?;
                }
                if !work.part.retry(std::mem::take(&mut work.inherited), span)? {
                    return Err(Ed2kError::Integrity(work.part.index as u16));
                }
                work.planned = None;
                work.lease = Some(lease);
                self.work = Some(work);
                return Ok(false);
            }
            Err(e) => return Err(e.into()),
        }
        if work.part.verified() {
            let sent = self.send(CANCEL, &[]).await;
            self.task.h.complete(&lease).await?;
            sent?;
            if let Some(up) = self.link.up.take().filter(|c| !c.is_cancelled()) {
                self.link.main = up;
                self.link.direction = Upload;
                self.stage = Stage::Serving;
                self.peer.set(PeerState::Serving);
            } else {
                return Ok(true);
            }
        }
        Ok(false)
    }

    async fn next(&mut self, input: &mut Input) -> Result<Option<Frame>> {
        let task = self.task;
        let budget = task.h.bandwidth();
        let read = super::wire::read(input, &budget);
        tokio::pin!(read);
        loop {
            let plan = self.plan()?;
            let active = self.work.as_ref().and_then(|work| work.lease.clone());
            let channel = self.link.main.clone();
            let disk = self.config.disk;
            let deadline = self.budget.deadline;
            let prepare = async {
                let Some(span) = plan else {
                    return std::future::pending().await;
                };
                let lease = if let Some(lease) = active {
                    lease
                } else {
                    let lease = channel.bind(task.h.download_ready(task.id).await?)?;
                    // 上一连接可能在写完最后一块与提交完整片之间中断。
                    if span.is_empty()
                        || (span.start.is_multiple_of(super::PART_SIZE)
                            && task.h.sealed_unit(&lease, span.start).await?.is_some())
                    {
                        return Ok::<_, Ed2kError>(Prepared::Verify(lease));
                    }
                    lease
                };
                Ok(Prepared::New(lease.reserve(disk, span, deadline).await?))
            };
            let ident_until = self.ident.as_ref().map(|i| i.until);
            let up = self.link.up.clone();
            let stopped = async {
                match &up {
                    Some(u) => u.cancelled().await,
                    None => std::future::pending().await,
                }
            };
            let until = if self.stage == Stage::Queue
                || (self.stage == Stage::Active
                    && self.work.as_ref().is_none_or(|w| w.pending.is_empty()))
                || (self.stage == Stage::Serving && *self.uploading.borrow())
            {
                deadline
            } else {
                self.phase_end
            };
            tokio::select! {
                biased;
                _ = channel.cancelled() => return Err(Cancelled),
                // 本机等候窗口不计入对端请求空闲时间。
                _ = self.uploading.changed() => {
                    if self.stage == Stage::Serving {
                        self.phase_end = Instant::now() + self.config.idle_timeout;
                    }
                }
                _ = stopped => {
                    self.uploads.cancel();
                    self.link.up=None;
                }
                _ = sleep_until(until) => return Err(Timeout),
                _ = sleep_until(ident_until.unwrap_or(deadline)), if ident_until.is_some() => {
                    if self.ident.take().is_some_and(|i| i.state == IdentState::Pending) {
                        self.peer.identify(IdentState::Failed);
                    }
                }
                _ = sleep_until(self.reask.unwrap_or(deadline)), if self.stage == Stage::Queue => {
                    self.ask_again().await?;
                }
                frame = &mut read => return frame,
                _ = self.availability.changed() => {
                    if self.blocked(Upload) && self.link.upload().is_some() {
                        self.uploads.cancel();
                        self.send(OUT,&[]).await?;
                    }
                }
                _ = self.changes.changed() => {},
                prepared = prepare => match prepared {
                    Err(Ed2kError::Kernel(Error::Blocked)) => continue,
                    Err(e) => return Err(e),
                    Ok(p) => if self.issue(p).await? {return Ok(None)},
                }
            }
        }
    }

    async fn identify(&mut self, frame: Frame) -> Result<()> {
        let Some(exchange) = &mut self.ident else {
            return Ok(());
        };
        let replies = tokio::select! {
            biased;
            _ = self.link.main.cancelled() => return Err(Cancelled),
            _ = sleep_until(exchange.until) => {
                if exchange.state == IdentState::Pending {
                    self.peer.identify(IdentState::Failed);
                }
                self.ident = None;
                return Ok(());
            }
            result = exchange.receive(frame) => result?,
        };
        self.peer.identify(exchange.state);
        if exchange.state == IdentState::Failed {
            self.ident = None;
        }
        for (op, data) in replies {
            self.send(op, &data).await?;
        }
        Ok(())
    }

    async fn drive(&mut self, input: &mut Input, first: Option<Frame>) -> Result<()> {
        if self.caps.ident {
            let ident = Exchange::start(self.task, self.config, self.caps.user)?;
            self.send(SEC_IDENT, &ident.challenge()).await?;
            self.peer.identify(IdentState::Pending);
            self.ident = Some(ident);
        }
        if self.link.direction == Download {
            self.begin().await?;
        }
        if let Some(frame) = first {
            self.respond(frame).await?;
        }
        loop {
            let Some(frame) = self.next(input).await? else {
                if self.stage != Stage::Serving && !self.task.complete() {
                    return Err(Ed2kError::Io(io::ErrorKind::UnexpectedEof));
                }
                return Ok(());
            };
            // 识别不占传输阶段，重复或未协商的身份帧不能续期。
            if matches!(frame.op, SEC_IDENT | PUBLIC_KEY | SIGNATURE) {
                self.identify(frame).await?;
                continue;
            }
            match frame.op {
                INFO | INFO_ANSWER => {
                    let answer =
                        hello::info(&frame, &mut self.caps, self.config, self.peer.sx.is_some())?;
                    if frame.op == INFO {
                        self.send(INFO_ANSWER, &answer).await?;
                    }
                }
                SX1_REQ | SX2_REQ => {
                    if let Some(sx) = &self.peer.sx {
                        sx.reply(self.task, self.caps, &self.link, &frame, &self.writer)
                            .await?;
                    }
                }
                SX1_RES | SX2_RES => {
                    if let Some(sx) = &mut self.peer.sx {
                        sx.receive(self.task, self.caps, &self.link, &frame);
                    }
                }
                NAME_REQ | STATE_REQ | HASH_REQ | START | REQUEST | REQUEST64 => {
                    self.respond(frame).await?
                }
                CANCEL if frame.data.is_empty() => {
                    self.uploads.cancel();
                    if self.link.direction == Upload {
                        return Ok(());
                    }
                    self.link.up = None;
                }
                SEND | SEND64 | ZPART | ZPART64 => {
                    if self.receive(frame, input).await? {
                        return Ok(());
                    }
                }
                _ => self.negotiate(frame).await?,
            }
        }
    }
}
