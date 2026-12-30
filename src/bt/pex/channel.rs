//! App 由任务统一发起通告，独立连接 API 自行安排通告。两者共用正文写锁和控制预算。
use super::{Core, Settings, book::Contact, reachable, wire};
use crate::{
    bt::{BtError, Config, Result, Task, extension::Extensions, mse::Negotiated},
    network::{
        ConnectionId,
        direct::{Link, Writer},
    },
};
use std::{
    collections::{BTreeMap, BTreeSet},
    io,
    net::SocketAddr,
    sync::Arc,
    time::Duration,
};
use tokio::time::{Instant, sleep_until};

pub(super) const MINUTE: Duration = Duration::from_secs(60);

pub(in crate::bt) struct Channel {
    pub(super) core: Arc<Core>,  // 保留注册表，关闭会话时由撤销信号终止交换
    pub(super) id: ConnectionId, // 唯一的物理连接
    last: Option<Instant>,       // 接收窗口起点，重复握手不重置
    strikes: u8,                 // 短时间连续发送时拒绝该对端
}

impl Drop for Channel {
    fn drop(&mut self) {
        let mut book = self.core.book.lock().unwrap();
        book.punch.remove(self.id);
        book.live.remove(&self.id);
        book.peer_changed = true;
        if self.core.batches.is_none() {
            book.withdraw(self.id);
        }
        drop(book);
        self.core.topology.send_replace(());
        self.core.changed.send_replace(());
    }
}

impl Channel {
    pub(in crate::bt) fn attach(
        task: &Task,
        config: &Config,
        link: &Link,
        socket: &crate::network::direct::Stream,
        info: &Negotiated,
    ) -> Option<Self> {
        Self::register(
            task,
            config,
            link,
            Contact {
                remote: socket.peer_addr().ok()?,
                local: socket.local_addr().ok()?,
                identity: info.peer_id,
                incoming: info.incoming,
                port: None,
                extension: None,
                reset: false,
                encrypted: false,
                utp: socket.utp().is_some(),
            },
        )
    }
    pub(in crate::bt) fn resumed(
        task: &Task,
        config: &Config,
        link: &Link,
        remote: SocketAddr,
        local: SocketAddr,
        identity: [u8; 20],
    ) -> Option<Self> {
        Self::register(
            task,
            config,
            link,
            Contact {
                remote,
                local,
                identity,
                incoming: false,
                port: None,
                extension: None,
                reset: false,
                encrypted: false,
                utp: false,
            },
        )
    }
    fn register(task: &Task, config: &Config, link: &Link, contact: Contact) -> Option<Self> {
        if task.torrent().is_private() {
            return None;
        }
        let core = task.pex().0.lock().unwrap().upgrade()?;
        if config.peer_id != core.settings.peer_id || core.capacity().ok()? == 0 {
            return None;
        }
        let id = link.main.connection()?;
        let mut book = core.book.lock().unwrap();
        book.live.insert(id, contact);
        book.peer_changed = true;
        drop(book);
        core.topology.send_replace(());
        core.changed.send_replace(());
        Some(Self {
            core,
            id,
            last: None,
            strikes: 0,
        })
    }
    pub(in crate::bt) fn settings(&self) -> Option<&Settings> {
        (!self.core.stop.is_cancelled()).then_some(&self.core.settings)
    }
    pub(in crate::bt) fn negotiate(&self, ext: &Extensions) {
        if self.core.stop.is_cancelled() {
            return;
        }
        let mut book = self.core.book.lock().unwrap();
        let changed = book.punch.negotiate(self.id, ext.holepunch);
        let Some(contact) = book.live.get_mut(&self.id) else {
            return;
        };
        let disabled = contact.extension.is_some() && ext.pex.is_none();
        if !changed
            && (contact.extension, contact.port, contact.encrypted)
                == (ext.pex, ext.port, ext.encrypted)
        {
            return;
        }
        let previous = contact.observed();
        contact.extension = ext.pex;
        contact.port = ext.port;
        contact.encrypted = ext.encrypted;
        // 入站 TCP 使用 p。出站 TCP 和 µTP 仍使用已连接的真实端点，
        // 对端补充监听端口不能撤销这种情况下仍有效的 CONNECT。
        let moved = previous != contact.observed();
        if disabled {
            contact.reset = true;
            if self.core.batches.is_none() {
                book.withdraw(self.id);
            }
        }
        book.peer_changed = true;
        if moved {
            book.punch.endpoint_changed(self.id);
        }
        drop(book);
        self.core.topology.send_replace(());
        self.core.changed.send_replace(());
    }

    pub(in crate::bt) fn receive(
        &mut self,
        body: &[u8],
        paused: bool,
        trace: &mut crate::bt::diagnostics::Trace,
    ) -> Result<()> {
        if self.core.stop.is_cancelled() {
            return Ok(());
        }
        let sender = self.core.book.lock().unwrap().live[&self.id];
        if sender.extension.is_none() {
            return Ok(());
        }
        let now = Instant::now();
        // 暂停期间的撤销即使早于下一接收窗口也要生效。仍沿用原限频，
        // 不允许通过撤回或重复握手清零累计违规次数。
        let early = self
            .last
            .is_some_and(|at| now - at < Duration::from_secs(55));
        if early {
            self.strikes += 1;
            if self.strikes >= 3 {
                return Err(BtError::Wire);
            }
            if !paused {
                return Ok(());
            }
        }
        let initial = self.last.is_none();
        if !early {
            self.last = Some(now);
            self.strikes = 0;
        }
        // 外层帧已经完整读完。坏批次仍占用接收窗口，但不更新引荐表，也不打断正文。
        let scoped = self.core.batches.is_some();
        if scoped && paused {
            return Ok(());
        }
        let mut delta = match if scoped {
            wire::additions(body, initial)
        } else {
            wire::parse(body, initial)
        } {
            Ok(delta) => delta,
            Err(BtError::Wire) => {
                trace.mark(
                    self.core.task,
                    crate::bt::diagnostics::Step::PexSkipped,
                    format_args!("bytes={}", body.len()),
                );
                return Ok(());
            }
            Err(error) => return Err(error),
        };
        let limit = if paused {
            // 混合增删批次只应用 dropped，不能在恢复后拨打暂停期间新增的节点。
            if delta.dropped.is_empty() {
                return Ok(());
            }
            delta.added.clear();
            0
        } else {
            let limit = self.core.capacity()?;
            let settings = &self.core.settings;
            delta.added.retain(|&addr| {
                reachable(sender.remote, addr)
                    && !sender.is_local(addr, settings)
                    && (settings.peer)(addr)
            });
            limit
        };
        crate::bt::bt_log!(
            "peer.pex task={} via={:?} added={} dropped={}",
            self.core.task.1,
            self.id,
            delta.added.len(),
            delta.dropped.len()
        );
        trace.emit(
            self.core.task,
            crate::bt::diagnostics::Step::PexReceived,
            format_args!(
                "added={} dropped={}",
                delta.added.len(),
                delta.dropped.len()
            ),
        );
        {
            let mut book = self.core.book.lock().unwrap();
            if scoped {
                let before = book.pending.len();
                for addr in delta.added {
                    if book.pending.len() >= limit {
                        break;
                    }
                    if addr != sender.remote
                        && Some(addr) != sender.endpoint()
                        && !book.live.values().any(|c| c.local == addr)
                    {
                        book.pending.insert(addr);
                    }
                }
                if book.pending.len() == before {
                    return Ok(());
                }
            } else {
                book.apply(self.id, delta, limit);
            }
        }
        self.core.changed.send_replace(());
        Ok(())
    }

    pub(in crate::bt) fn sender(&self, conn: u32) -> Sender {
        Sender {
            batches: self.core.batches.as_ref().map(|tx| tx.subscribe()),
            conn,
            core: self.core.clone(),
            id: self.id,
        }
    }
}

pub(in crate::bt) struct Sender {
    batches: Option<tokio::sync::broadcast::Receiver<super::Batch>>,
    conn: u32,
    core: Arc<Core>,  // 只读连接快照，不持有 TCP 会话
    id: ConnectionId, // 当前接收者
}

impl Sender {
    fn current(&self) -> Option<(u8, BTreeMap<SocketAddr, u8>)> {
        if self.core.capacity().ok()? == 0 {
            return None;
        }
        let snapshot = self
            .core
            .book
            .lock()
            .unwrap()
            .outbound(self.id, &self.core.settings)?;
        let mut live = BTreeMap::new();
        for (addr, flags) in snapshot.items {
            if (self.core.settings.forward)(snapshot.remote, addr) {
                live.entry(addr)
                    .and_modify(|f| *f |= flags)
                    .or_insert(flags);
            }
        }
        Some((snapshot.code, live))
    }

    fn shared_update(&self, batch: &super::Batch) -> Option<(Vec<u8>, usize, usize)> {
        let (code, mut live) = self.current()?;
        let to = *self.core.book.lock().unwrap().live.get(&self.id)?;
        let current = batch.task.source_addresses(&batch.current);
        live.retain(|addr, _| current.contains(addr));
        let mut previous = BTreeSet::new();
        for addr in batch.task.source_addresses(&batch.previous) {
            // 尚在全局快照、但对此连接不可见的地址不能作为 dropped 泄漏。
            if current.contains(&addr) {
                if live.contains_key(&addr) {
                    previous.insert(addr);
                }
            } else if addr != to.remote
                && Some(addr) != to.endpoint()
                && !to.is_local(addr, &self.core.settings)
                && reachable(to.remote, addr)
                && (self.core.settings.forward)(to.remote, addr)
            {
                previous.insert(addr);
            }
        }
        let update = wire::diff(code, &previous, &live)?;
        Some((
            update.packet,
            update.next.difference(&previous).count(),
            previous.difference(&update.next).count(),
        ))
    }
    async fn shared(
        &self,
        writer: &Writer,
        gate: crate::bt::session::Gate,
        mut batches: tokio::sync::broadcast::Receiver<super::Batch>,
    ) -> Result<()> {
        use tokio::sync::broadcast::error::RecvError;
        loop {
            let batch = tokio::select! {
                biased;
                _=self.core.stop.cancelled()=>return Ok(()),
                result=batches.recv()=>match result{
                    Ok(batch)=>batch,
                    Err(RecvError::Lagged(_))=>continue,
                    Err(RecvError::Closed)=>return Ok(()),
                }
            };
            if gate.paused() {
                continue;
            }
            let Some((packet, added, dropped)) = self.shared_update(&batch) else {
                continue;
            };
            match writer
                .optional_control(&packet, &self.core.stop, tokio::time::sleep(MINUTE), || {
                    !gate.paused()
                        && self
                            .shared_update(&batch)
                            .is_some_and(|new| new.0 == packet)
                })
                .await
            {
                Ok(true) => crate::diagnostics::bt(
                    self.core.task,
                    "peer_step",
                    false,
                    format_args!(
                        "state=PexSent conn={} added={} dropped={}",
                        self.conn, added, dropped
                    ),
                ),
                Ok(false) => {}
                Err(e) if e.kind() == io::ErrorKind::WouldBlock => {}
                Err(e) => return Err(e.into()),
            }
        }
    }
    async fn run(mut self, writer: &Writer, mut gate: crate::bt::session::Gate) -> Result<()> {
        if let Some(rx) = self.batches.take() {
            return self.shared(writer, gate, rx).await;
        }
        let mut changes = self.core.topology.subscribe();
        let mut sent = BTreeSet::new();
        let mut due = Instant::now();
        loop {
            tokio::select! {
                biased;
                _=self.core.stop.cancelled()=>return Ok(()),
                _=sleep_until(due)=>{}
            }
            if gate.paused() {
                tokio::select! {
                    _=self.core.stop.cancelled()=>return Ok(()),
                    state=gate.next()=>{state?;continue;}
                }
            }
            changes.borrow_and_update();
            // 对端关闭再开启时从空快照重新公告，仍然沿用上一条成功消息的限频时间。
            if self
                .core
                .book
                .lock()
                .unwrap()
                .live
                .get_mut(&self.id)
                .is_some_and(|c| std::mem::take(&mut c.reset))
            {
                sent.clear();
            }
            let batch = self
                .current()
                .and_then(|(code, live)| wire::diff(code, &sent, &live));
            let Some(batch) = batch else {
                // 即使拓扑没有变化也要定期复核用户策略，但不发送空帧。
                tokio::select! {
                    _=self.core.stop.cancelled()=>return Ok(()),
                    _=changes.changed()=>{},
                    state=gate.next()=>{state?;},
                    _=tokio::time::sleep(MINUTE)=>{}
                }
                continue;
            };
            // 握手编号、邻居或策略可能在等待写锁期间改变。旧批次整体废弃，重新计算增量。
            let result = writer
                .optional_control(
                    &batch.packet,
                    &self.core.stop,
                    async {
                        let _ = changes.changed().await;
                    },
                    || {
                        !gate.paused()
                            && self
                                .current()
                                .and_then(|(id, live)| wire::diff(id, &sent, &live))
                                .is_some_and(|new| new.packet == batch.packet)
                    },
                )
                .await;
            match result {
                Ok(true) => {
                    crate::diagnostics::bt(
                        self.core.task,
                        "peer_step",
                        false,
                        format_args!(
                            "state=PexSent conn={} added={} dropped={}",
                            self.conn,
                            batch.next.difference(&sent).count(),
                            sent.difference(&batch.next).count()
                        ),
                    );
                    sent = batch.next;
                }
                Ok(false) if self.core.stop.is_cancelled() => break,
                Ok(false) => continue,
                Err(e) if e.kind() == io::ErrorKind::WouldBlock => {}
                Err(e) => return Err(e.into()),
            }
            due = Instant::now() + MINUTE;
        }
        Ok(())
    }
}

// 可选扩展停用只结束交换，不能抢先结束正文会话。
pub(in crate::bt) async fn serve(
    sender: Option<Sender>,
    writer: Writer,
    gate: crate::bt::session::Gate,
) -> Result<()> {
    if let Some(sender) = sender {
        sender.run(&writer, gate).await?;
    }
    std::future::pending().await
}
