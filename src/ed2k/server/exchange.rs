//! 每条连接一个读循环和一个写循环。读半帧期间不取消读，等上传预算时仍可接收回复。
use super::{
    Catalog, Session, State,
    catalog::{Command, Index, Offer, Pending},
    transport::{Output, Transport},
    wire::{self, Event},
};
use crate::ed2k::diagnostics::record;
use crate::{
    Bandwidth, Direction,
    ed2k::{Ed2kError, Hash, Result, wire::CONTROL_MAX},
    network::ServerAttempt,
};
use std::{io, sync::Arc, time::Duration};
use tokio::{
    io::{AsyncRead, AsyncReadExt},
    sync::watch,
    time::{Instant, sleep_until, timeout},
};

const REASK: Duration = Duration::from_secs(800);
const REPLY: Duration = Duration::from_secs(30);
const OFFER_GAP: Duration = Duration::from_secs(60);
const BATCH: usize = 200;
const BURST: u32 = 5;
const REFILL: Duration = Duration::from_secs(20);

// 每个服务器 IP 单独保留协议频率历史，重连不会重置。字节与消息仍由共享限速器批准。
pub(super) struct Pace {
    credit: u32,
    last: Instant,
    offer_at: Instant,
}

impl Default for Pace {
    fn default() -> Self {
        let now = Instant::now();
        Self {
            credit: BURST,
            last: now,
            offer_at: now,
        }
    }
}

impl Pace {
    fn replenish(&mut self, now: Instant) {
        let elapsed = now.saturating_duration_since(self.last).as_secs() / REFILL.as_secs();
        let added = elapsed.min(u64::from(BURST)) as u32;
        self.credit = BURST.min(self.credit + added);
        if self.credit == BURST {
            self.last = now;
        } else {
            self.last += REFILL * added;
        }
    }
}

enum Action {
    Callback(Arc<super::callback::Request>),
    Query(Hash, Arc<()>),
    Publish(Vec<(Hash, Offer)>),
    KeepAlive(Instant),
}

struct Outgoing {
    bytes: Vec<u8>,
    action: Action,
    session: Session,
}

impl Outgoing {
    // 每次底层短写前重新确认。若半帧被撤销，只能断开以保持协议边界。
    fn valid(&self, index: &Index) -> bool {
        if !index.session.is_some_and(|s| {
            s.id == self.session.id
                && s.flags == self.session.flags
                && s.generation == self.session.generation
        }) {
            return false;
        }
        match &self.action {
            Action::Callback(r) => r.valid(index),
            Action::Query(hash, grant) => index
                .files
                .get(hash)
                .and_then(|g| g.grant.as_ref())
                .is_some_and(|g| Arc::ptr_eq(g, grant)),
            Action::Publish(files) => files.iter().all(|(hash, offer)| {
                index
                    .files
                    .get(hash)
                    .is_some_and(|g| !g.published && g.offer.as_ref() == Some(offer))
            }),
            Action::KeepAlive(last) => index.activity == Some(*last),
        }
    }

    fn commit(self, index: &mut Index, pace: &mut Pace) {
        let now = Instant::now();
        index.activity = Some(now);
        match self.action {
            Action::Callback(r) => {
                index.callbacks.sent(&r, now);
                index.last = None;
            }
            Action::Query(hash, grant) => {
                pace.replenish(now);
                pace.credit -= 1;
                let group = index.files.get_mut(&hash).unwrap();
                for m in group.members.iter().filter(|m| m.query.is_some()) {
                    record(
                        Some(m.id),
                        "query",
                        false,
                        format_args!(
                            "generation={} credit={} reask_s={}",
                            self.session.generation,
                            pace.credit,
                            REASK.as_secs()
                        ),
                    );
                }
                group.due = now + REASK;
                group.answer = None;
                index.last = Some(Command::Query(hash));
                index.pending.insert(
                    hash,
                    Pending {
                        sent: now,
                        grant,
                        until: now + REPLY,
                    },
                );
            }
            Action::Publish(files) => {
                pace.offer_at = now + OFFER_GAP;
                index.last = Some(Command::Offer(
                    files.iter().map(|(hash, _)| *hash).collect(),
                ));
                for (hash, _) in files {
                    index.files.get_mut(&hash).unwrap().published = true;
                }
            }
            Action::KeepAlive(_) => index.last = None,
        }
    }
}

enum Next {
    Send(Outgoing),
    Sleep(Option<Instant>),
}

fn plan(catalog: &Catalog, pace: &mut Pace, idle: Option<Duration>, bw: &Bandwidth) -> Next {
    let mut index = catalog.index.lock().unwrap();
    let Some(session) = index.session else {
        return Next::Sleep(None);
    };
    let now = Instant::now();
    pace.replenish(now);
    // 应答超时与常规重询是两个时钟。及时清理过期请求，同时遵守服务器的重询间隔。
    let Index { files, pending, .. } = &mut *index;
    pending.retain(|hash, p| {
        if p.until > now {
            return true;
        }
        if let Some(group) = files.get(hash).filter(|g| g.accepts(p)) {
            for m in group.members.iter().filter(|m| m.query.is_some()) {
                record(
                    Some(m.id),
                    "query_timeout",
                    true,
                    format_args!(
                        "generation={} timeout_s={} retry_s={}",
                        session.generation,
                        REPLY.as_secs(),
                        group.due.saturating_duration_since(now).as_secs()
                    ),
                );
            }
        }
        false
    });
    if let Some(r) = index.callbacks.next(&index) {
        return Next::Send(Outgoing {
            session,
            bytes: wire::callback(r.id),
            action: Action::Callback(r),
        });
    }
    let mut wake = index.pending.values().map(|p| p.until).min();
    let mut wait = |at| wake = Some(wake.map_or(at, |old: Instant| old.min(at)));
    let mut first = None;
    let mut records = Vec::new();
    let mut files = Vec::new();
    for (&hash, group) in &index.files {
        if !session.supports(group.size) {
            continue;
        }
        if let Some(grant) = &group.grant {
            let mut at = group.due;
            if let Some(pending) = index.pending.get(&hash) {
                at = at.max(pending.until);
            }
            if pace.credit == 0 {
                at = at.max(pace.last + REFILL);
            }
            if at > now {
                wait(at);
            } else if first.as_ref().is_none_or(|(due, _, _, _)| group.due < *due) {
                first = Some((group.due, hash, group.size, grant.clone()));
            }
        }
        if let Some(offer) = &group.offer
            && !group.published
            && files.len() < BATCH
        {
            if pace.offer_at > now {
                wait(pace.offer_at);
                continue;
            }
            let record = wire::record(session, catalog.port.get(), hash, group.size, offer);
            // 报文计数只包括过滤及容量检查后真正入选的记录。
            let len = records.len() + record.len() + 10;
            if len <= CONTROL_MAX + 6 && bw.fits_control(Direction::Upload, len) {
                files.push((hash, offer.clone()));
                records.extend(record);
            } else {
                wait(now + Duration::from_secs(1));
            }
        }
    }
    if let Some((_, hash, size, grant)) = first {
        return Next::Send(Outgoing {
            session,
            action: Action::Query(hash, grant),
            bytes: wire::query(hash, size, session, catalog.peer_crypt),
        });
    }
    if !files.is_empty() {
        return Next::Send(Outgoing {
            session,
            bytes: wire::publish(files.len(), &records),
            action: Action::Publish(files),
        });
    }
    if let (Some(idle), Some(last)) = (idle, index.activity) {
        if last + idle <= now {
            return Next::Send(Outgoing {
                session,
                action: Action::KeepAlive(last),
                bytes: wire::keep_alive(),
            });
        }
        wait(last + idle);
    }
    Next::Sleep(wake)
}

async fn write(
    socket: &mut Output,
    link: &ServerAttempt<'_>,
    catalog: &Catalog,
    outgoing: Outgoing,
    pace: &mut Pace,
) -> Result<()> {
    let mut sent = 0;
    loop {
        socket.writable().await?;
        let mut index = catalog.index.lock().unwrap();
        if !outgoing.valid(&index) {
            return if sent == 0 {
                Ok(())
            } else {
                Err(Ed2kError::Cancelled)
            };
        }
        match socket.try_write(link, &outgoing.bytes[sent..]) {
            Ok(0) => return Err(io::Error::from(io::ErrorKind::WriteZero).into()),
            Ok(n) => sent += n,
            Err(e) if e.kind() == io::ErrorKind::WouldBlock => continue,
            Err(e) => return Err(e.into()),
        }
        if sent == outgoing.bytes.len() {
            outgoing.commit(&mut index, pace);
            catalog.changed.send_replace(());
            return Ok(());
        }
    }
}

async fn writer(
    socket: &mut Output,
    link: &ServerAttempt<'_>,
    catalog: &Catalog,
    bw: &Bandwidth,
    pace: &mut Pace,
    idle: Option<Duration>,
) -> Result<()> {
    let mut changed = catalog.changed.subscribe();
    loop {
        changed.borrow_and_update();
        let outgoing = match plan(catalog, pace, idle, bw) {
            Next::Send(frame) => frame,
            Next::Sleep(at) => {
                tokio::select! {
                    _ = changed.changed() => (),
                    _ = async { if let Some(at) = at { sleep_until(at).await; } }, if at.is_some() => (),
                }
                continue;
            }
        };
        // 预算等待期间撤权立即退出队列，没有发送的查询不扣服务器频率额度。
        let permit = tokio::select! {
            biased;
            _ = changed.changed() => continue,
            result = bw.control_message(Direction::Upload, outgoing.bytes.len(), &link.cancel, || Ok(())) => result,
        };
        if let Err(e) = permit {
            if matches!(
                e.kind(),
                io::ErrorKind::WouldBlock | io::ErrorKind::InvalidInput
            ) {
                tokio::time::sleep(Duration::from_secs(1)).await;
                continue;
            }
            return Err(e.into());
        }
        timeout(link.timeout, write(socket, link, catalog, outgoing, pace))
            .await
            .map_err(|_| Ed2kError::Timeout)??;
    }
}

async fn reader(
    mut socket: impl AsyncRead + Unpin,
    link: &ServerAttempt<'_>,
    catalog: &Catalog,
    bw: &Bandwidth,
    state: &watch::Sender<State>,
    mut session: Session,
) -> Result<()> {
    loop {
        let protocol = socket.read_u8().await?;
        let started = Instant::now();
        let event = timeout(link.timeout, wire::receive(link, &mut socket, bw, protocol))
            .await
            .map_err(|_| Ed2kError::Timeout)??;
        let now = Instant::now();
        let mut index = catalog.index.lock().unwrap();
        index.activity = Some(now);
        match event {
            Event::Sources(hash, list) => {
                if index.pending.get(&hash).is_some_and(|p| p.sent > started) {
                    continue;
                }
                let Some(pending) = index.pending.remove(&hash) else {
                    continue;
                };
                if matches!(index.last, Some(Command::Query(h)) if h == hash) {
                    index.last = None;
                }
                if pending.until > now
                    && let Some(group) = index.files.get_mut(&hash)
                    && group.accepts(&pending)
                {
                    let received = list.len();
                    let candidates = session.candidates(catalog, list);
                    for m in group.members.iter().filter(|m| m.query.is_some()) {
                        record(
                            Some(m.id),
                            "sources",
                            false,
                            format_args!(
                                "generation={} received={} candidates={} elapsed_ms={}",
                                session.generation,
                                received,
                                candidates.len(),
                                now.duration_since(pending.sent).as_millis()
                            ),
                        );
                    }
                    group.answer = Some((now, candidates));
                }
                // 旧请求已收尾，等待同哈希的恢复或重加任务可以立即重询。
                catalog.changed.send_replace(());
                continue;
            }
            Event::Callback(addr, user, options) => {
                index.invitations.deliver(started, addr, user, options);
                continue;
            }
            Event::Assigned(id, flags) => {
                if session.id != id {
                    index.reset_callbacks();
                }
                session.id = id;
                session.flags = flags;
                catalog.changed.send_replace(());
            }
            Event::Statistics(stats) => session.statistics = Some(stats),
            Event::Reject => {
                // 在线 REJECT 没有请求编号。仅回退最近一条命令的状态，保留原频率限制。
                match index.last.take() {
                    Some(Command::Query(hash)) => {
                        if let Some(pending) = index.pending.remove(&hash)
                            && let Some(group) =
                                index.files.get(&hash).filter(|g| g.accepts(&pending))
                        {
                            for m in group.members.iter().filter(|m| m.query.is_some()) {
                                record(
                                    Some(m.id),
                                    "query_rejected",
                                    true,
                                    format_args!("generation={}", session.generation),
                                );
                            }
                        }
                    }
                    Some(Command::Offer(hashes)) => {
                        for hash in hashes {
                            if let Some(group) = index.files.get_mut(&hash) {
                                group.published = false;
                            }
                        }
                    }
                    None => continue,
                }
                catalog.changed.send_replace(());
                continue;
            }
            Event::Ignore => continue,
        }
        index.session = Some(session);
        drop(index);
        state.send_if_modified(|old| {
            let changed = *old != State::Online(session);
            *old = State::Online(session);
            changed
        });
    }
}

pub(super) struct Online<'a> {
    pub link: &'a ServerAttempt<'a>,
    pub catalog: &'a Catalog,
    pub bw: &'a Bandwidth,
    pub state: &'a watch::Sender<State>,
    pub idle: Option<Duration>,
}

impl Online<'_> {
    pub async fn serve(self, socket: Transport, session: Session, pace: &mut Pace) -> Result<()> {
        let Transport { input, mut output } = socket;
        self.catalog.session(Some(session));
        self.state.send_replace(State::Online(session));
        tokio::select! {
            result = reader(input, self.link, self.catalog, self.bw, self.state, session) => result,
            result = writer(&mut output, self.link, self.catalog, self.bw, pace, self.idle) => result,
        }
    }
}

impl Drop for Online<'_> {
    fn drop(&mut self) {
        self.catalog.session(None);
    }
}
