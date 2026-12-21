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
use sha2::{Digest, Sha256};
use std::{io, ops::Range};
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
    part: Part,
    offset: u64,
    digest: Sha256,
}

enum Prepared {
    New(RequestLease),
    Sealed(Lease, Unit),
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
    pending: Option<Pending>,
    changes: watch::Receiver<()>,
    availability: watch::Receiver<()>,
    deadline: Instant,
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
    deadline: Instant,
) -> Result<()> {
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
        pending: None,
        changes: task.changes(),
        availability: task.h.bandwidth().availability(),
        deadline,
        phase_end: Instant::now() + config.idle_timeout,
        reask: None,
    };
    tokio::select! {
        result = session.drive(&mut input, first) => result,
        result = upload::serve(task, config, writer, rx, busy, deadline) => result,
    }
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
        if self.stage != Stage::Active || self.pending.is_some() || self.blocked(Download) {
            return Ok(None);
        }
        if self.work.is_none() {
            let Some(part) = self.task.claim(&self.remote) else {
                if self.task.needed(&self.remote) {
                    return Ok(None);
                }
                return Err(Ed2kError::Unavailable);
            };
            self.peer.set(PeerState::Transferring(part.index as u16));
            let offset = self.task.file.span(part.index).start;
            self.work = Some(Work {
                part,
                offset,
                digest: Sha256::new(),
            });
        }
        let work = self.work.as_ref().ok_or(Wire)?;
        let end = self.task.file.span(work.part.index).end;
        Ok(Some(
            work.offset
                ..end.min(work.offset + BLOCK_SIZE.min(self.task.h.max_request_bytes()) as u64),
        ))
    }

    async fn issue(&mut self, prepared: Prepared) -> Result<bool> {
        let window = match prepared {
            Prepared::Sealed(lease, unit) => return self.commit(lease, unit).await,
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
        self.pending = Some(Pending::new(window));
        self.phase_end = Instant::now() + self.config.idle_timeout;
        Ok(false)
    }

    async fn receive(&mut self, frame: Frame, input: &mut Input) -> Result<bool> {
        let pending = self.pending.as_mut().ok_or(Wire)?;
        let read = pending.read(
            &frame,
            input,
            self.task.file,
            self.caps.compression,
            self.caps.large,
            self.config.idle_timeout,
        );
        let done = tokio::select! {
            biased;
            _ = self.link.main.cancelled() => return Err(Cancelled),
            res = read => res?,
        };
        self.phase_end = Instant::now() + self.config.idle_timeout;
        if !done {
            return Ok(false);
        }
        let Pending { window, data, .. } = self.pending.take().ok_or(Wire)?;
        let lease = window.owner().clone();
        let work = self.work.as_mut().ok_or(Wire)?;
        work.digest.update(&data);
        work.offset = window.interval().end;
        self.task.h.write(window, data).await?;
        let range = self.task.file.span(work.part.index);
        if work.offset < range.end {
            return Ok(false);
        }
        let unit = Unit {
            range,
            sha256: work.digest.clone().finalize().into(),
            evidence: Evidence::Ed2k {
                part: work.part.expected,
            },
        };
        self.commit(lease, unit).await
    }

    async fn commit(&mut self, lease: Lease, unit: Unit) -> Result<bool> {
        let part = self.work.take().ok_or(Wire)?.part;
        if unit.range != self.task.file.span(part.index)
            || unit.evidence
                != (Evidence::Ed2k {
                    part: part.expected,
                })
        {
            return Err(Error::InvalidStore.into());
        }
        self.task
            .h
            .verify_unit(&lease, unit)
            .await
            .map_err(|e| match e {
                Error::NotVerified => Ed2kError::Integrity(part.index as u16),
                other => other.into(),
            })?;
        if part.verified() {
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
            let channel = self.link.main.clone();
            let disk = self.config.disk;
            let deadline = self.deadline;
            let prepare = async {
                let Some(span) = plan else {
                    return std::future::pending().await;
                };
                let lease = channel.bind(task.h.download_ready(task.id).await?)?;
                if span.start.is_multiple_of(super::PART_SIZE)
                    && let Some(unit) = task.h.sealed_unit(&lease, span.start).await?
                {
                    return Ok::<_, Ed2kError>(Prepared::Sealed(lease, unit));
                }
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
                || (self.stage == Stage::Active && self.pending.is_none())
                || (self.stage == Stage::Serving && *self.uploading.borrow())
            {
                deadline
            } else {
                self.phase_end
            };
            tokio::select! {
                biased;
                _ = channel.cancelled() => return Err(Cancelled),
                // 本机排队和发送受会话总时限约束，完成之后重新计对端空闲时间。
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
            if self.stage == Stage::Serving {
                self.phase_end = Instant::now() + self.config.idle_timeout;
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
