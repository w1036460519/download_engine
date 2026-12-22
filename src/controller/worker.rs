//! 命令状态和调度队列只由这一个任务修改。等待收尾时不阻塞其他目标。
use super::{
    Command, Config, Message, OperationId, Outcome, Query, Target, TaskView, operation::Journal,
    scheduler::Scheduler,
};
use crate::{Engine, Error, TaskId, storage::Store};
use std::time::Duration;
use std::{collections::VecDeque, sync::Arc};
use tokio::sync::{Notify, mpsc};

mod commands;
mod limits;
mod persistence;
mod queries;
use queries::Change;

struct Pending {
    cleanup: Option<tokio::sync::oneshot::Receiver<Result<(), Error>>>,
    verification:
        Option<tokio::sync::oneshot::Receiver<Result<crate::storage::CheckedFile, Error>>>,
    id: OperationId,
    command: Command,
    started: bool,
}

impl Command {
    fn target(&self) -> Option<Target> {
        match self {
            Self::Add { .. }
            | Self::AddLayout { .. }
            | Self::PrepareMagnet { .. }
            | Self::SetSlots(_) => None,
            Self::SetLimit { scope, .. } => match scope {
                crate::Scope::Task(id, _) => Some(Target::Task(*id)),
                _ => None,
            },
            Self::Pause(scope) | Self::Resume(scope) => Some(*scope),
            Self::BindMagnet { task, .. }
            | Self::SelectBt { task, .. }
            | Self::Finalize(task, _)
            | Self::Remove(task)
            | Self::Purge(task)
            | Self::Sharing(task, _)
            | Self::Policy(task, _)
            | Self::Priority(task, _) => Some(Target::Task(*task)),
        }
    }
}

pub(super) struct Worker {
    updates: tokio::sync::watch::Sender<()>,
    server: Option<std::sync::Weak<dyn super::PublicationIndex>>, // 引擎退出不依赖 Server 句柄释放
    network: crate::network::Network,
    online: bool,
    deadline: Option<tokio::time::Instant>,
    pub(super) sync_slots: Arc<tokio::sync::Semaphore>,
    engine: Engine,
    store: Option<Store>,
    slots_set: bool,
    limits: std::collections::HashMap<crate::Scope, super::SavedLimit>,
    scheduler: Scheduler,
    journal: Journal,
    pending: VecDeque<Pending>,
    queries: mpsc::Receiver<Query>, // 独立于命令队列的有界读请求

    bound: usize,
    changed: Arc<Notify>,
}

impl Drop for Worker {
    fn drop(&mut self) {
        // 异常中止时仍撤销外部持有的网络管理器和连接许可。
        self.network.close();
    }
}

impl Worker {
    pub fn new(
        engine: Engine,
        config: Config,
        changed: Arc<Notify>,
        pool: crate::transfer::Pool,
        network: crate::network::Network,
        queries: mpsc::Receiver<Query>,
        updates: tokio::sync::watch::Sender<()>,
    ) -> Self {
        let bound = config.queue_capacity.get();
        Self {
            updates,
            server: None,
            network,
            online: true,
            deadline: None,
            engine,
            store: None,
            sync_slots: Arc::new(tokio::sync::Semaphore::new(
                bound.min(config.windows.disk_jobs),
            )),
            slots_set: false,
            limits: Default::default(),
            scheduler: Scheduler::new(config.slots, bound, changed.clone(), pool),
            journal: Journal::new(config.completed_history.get()),
            pending: VecDeque::new(),
            queries,
            bound,
            changed,
        }
    }

    fn refresh_service(&mut self) {
        self.network
            .pause_bt_ports(self.scheduler.gates.blocked(crate::Protocol::Bt));
        self.network
            .pause_ed2k(self.scheduler.gates.blocked(crate::Protocol::Ed2k));
        self.network.wake_discovery();
        self.refresh_clock();
        self.reconcile_network();
    }

    fn refresh_clock(&mut self) {
        self.deadline =
            self.engine
                .service_deadline(self.online, self.scheduler.slots.uploads != 0, |p| {
                    self.scheduler.gates.blocked(p)
                });
    }

    fn reconcile_ed2k(&self, task: Option<TaskId>) {
        let online = self.online && !self.scheduler.gates.blocked(crate::Protocol::Ed2k);
        self.network.reconcile_kad(task, |id, size| {
            let (query, share) = self.engine.ed2k_access(id, size, online);
            (query, share.is_some())
        });
        if let Some(server) = self.server.as_ref().and_then(std::sync::Weak::upgrade) {
            server.reconcile(task, &|id, size| self.engine.ed2k_access(id, size, online));
        }
    }

    fn reconcile_network(&self) {
        self.reconcile_ed2k(None);
        self.network.reconcile(|id, direction| {
            if !self.online {
                return Err(Error::Closed);
            }
            let protocol = self.engine.check_channel(id, direction)?;
            if self.scheduler.gates.blocked(protocol) {
                return Err(Error::Paused);
            }
            Ok(())
        });
    }

    fn binding(&self, id: TaskId) -> bool {
        self.pending
            .iter()
            .any(|p| matches!(p.command, Command::BindMagnet { task, .. } if task == id))
    }

    pub async fn run(mut self, mut receiver: mpsc::Receiver<Message>) {
        let mut availability = self.engine.bandwidth().availability();
        self.refresh_service();
        let mut shutdown = None;
        let mut flush = self.store.as_ref().map(|_| {
            let period = Duration::from_secs(30);
            let mut timer = tokio::time::interval_at(tokio::time::Instant::now() + period, period);
            timer.set_missed_tick_behavior(tokio::time::MissedTickBehavior::Skip);
            timer
        });
        let result = loop {
            let deadline = self.deadline;
            let inbound = self.network.admission_deadline();
            tokio::select! {
                _=async{if let Some(at)=inbound{tokio::time::sleep_until(at).await;}},if inbound.is_some()=>self.network.expire_admissions(),
                _ = async { if let Some(at)=deadline { tokio::time::sleep_until(at).await; } }, if deadline.is_some() => {
                    self.refresh_service();
                    if let Err(error) = self.flush().await {break Err(error);}
                }
                _ = availability.changed() => self.refresh_clock(),
                _ = self.changed.notified() => {
                    if self.scheduler.slots.uploads == 0 {
                        self.refresh_clock();
                    }
                    self.reconcile_network();
                },
                _ = async {if let Some(timer)=&mut flush {timer.tick().await;}}, if self.store.is_some() => {
                    if let Err(error) = self.flush().await {break Err(error);}
                }
                Some(query) = self.queries.recv() => self.answer(query),
                message = receiver.recv() => {
                    match message {
                        Some(Message::Shutdown(reply))=>{shutdown=Some(reply);break Ok(());}
                        None|Some(Message::Close)=>break Ok(()),
                        Some(message)=>if let Err(error)=self.handle(message).await {break Err(error);},
                    }
                },
            }
            self.scheduler.reap();
            if let Err(error) = self.advance_commands().await {
                break Err(error);
            }
            self.scheduler.dispatch(&mut self.engine);
        };
        self.queries.close();
        while self.queries.try_recv().is_ok() {}
        drop(receiver);
        self.online = false;
        self.network.close();
        self.refresh_service();
        self.engine.interrupt(None);
        self.scheduler.close();
        while self.scheduler.active(Target::All, false) || self.network.stop(Target::All, false) {
            self.changed.notified().await;
        }
        // 事务失败后内存可能已领先于数据库。此时不能再用内存覆盖可靠状态。
        let result = if result.is_ok() {
            match self.drain_pending().await {
                Ok(()) => self.flush().await,
                Err(error) => Err(error),
            }
        } else {
            result
        };
        if let Some(reply) = shutdown {
            let _ = reply.send(result);
        }
    }

    async fn handle(&mut self, message: Message) -> Result<(), Error> {
        match message {
            Message::Ed2kHashes(id, hashes, reply) => {
                let result = async {
                    let state = self.engine.snapshot(id)?;
                    if state.protocol != crate::Protocol::Ed2k {
                        return Err(Error::InvalidInput);
                    }
                    if state.deleting {
                        return Err(Error::Deleting);
                    }
                    self.database(Change::Stable, move |db| db.ed2k_hashes(id, hashes))
                        .await
                }
                .await;
                let _ = reply.send(result);
            }
            Message::HttpOutput(id, reply) => {
                let _ = reply.send(self.engine.http_output(id));
            }
            Message::CheckHttp(id, fingerprint, reply) => {
                let _ = reply.send(self.engine.check_http(id, &fingerprint));
            }
            Message::CheckP2pSource(id, key, layout, reply) => {
                let result = self.engine.snapshot(id).and_then(|snapshot| {
                    if key.protocol != snapshot.protocol
                        || !matches!(
                            snapshot.protocol,
                            crate::Protocol::Bt | crate::Protocol::Ed2k
                        )
                        || (layout.is_none() && snapshot.protocol != crate::Protocol::Bt)
                    {
                        return Err(Error::Unsupported);
                    }
                    let existing = if matches!(layout, Some(crate::storage::Layout::Torrent { .. }))
                    {
                        self.engine.match_torrent(id, &key, layout.as_ref())?
                    } else if layout.is_some() {
                        self.engine.duplicate(&key, layout.as_ref())?
                    } else {
                        self.engine.magnet_id(&key)?
                    };
                    if existing != Some(id) {
                        return Err(Error::Conflict);
                    }
                    if self.engine.recovery_blocked(id)? {
                        return Err(Error::Storage);
                    }
                    Ok(self.engine.current_disk(id).cloned())
                });
                let _ = reply.send(result);
            }
            Message::HttpProbe(id, fingerprint, reply) => {
                let result = if self.scheduler.gates.blocked(crate::Protocol::Http) || !self.online
                {
                    Err(Error::Paused)
                } else {
                    self.engine
                        .http_probe(id, &fingerprint)
                        .and_then(|run| self.scheduler.probe(run))
                };
                let _ = reply.send(result);
            }
            Message::HttpBody(lease, offset, length, reply) => {
                let result = async {
                    self.engine.begin_http_body(&lease.run, offset, length)?;
                    if offset == 0 {
                        let task = self.saved(lease.run.task_id())?;
                        self.database(Change::State(Target::Task(task.id)), move |db| {
                            db.revoke(&task)
                        })
                        .await?;
                    }
                    Ok(())
                }
                .await;
                let _ = reply.send(result);
                if matches!(
                    result,
                    Err(Error::Storage | Error::InvalidStore | Error::Busy)
                ) {
                    return result;
                }
            }
            Message::ServerLease(catalog, reply) => {
                let lease = self.network.server_lease();
                if lease.is_ok() {
                    self.server = Some(catalog);
                }
                let _ = reply.send(Ok(lease));
            }
            Message::Ed2kTask(id, reply) => {
                let result = self.engine.snapshot(id).and_then(|task| {
                    if task.deleting {
                        return Err(Error::Deleting);
                    }
                    self.reconcile_ed2k(Some(id));
                    Ok(())
                });
                let _ = reply.send(result);
            }
            Message::KadLease(reply) => {
                let _ = reply.send(Ok(self.network.kad_lease()));
            }
            Message::DhtLease(reply) => {
                let _ = reply.send(Ok(self.network.dht_lease()));
            }
            Message::TrackerResume(id, data, reply) => {
                let result = async {
                    let task = self.engine.snapshot(id)?;
                    if task.protocol != crate::Protocol::Bt || task.deleting {
                        return Err(Error::Conflict);
                    }
                    self.database(Change::Stable, move |db| db.tracker_resume(id, data))
                        .await
                }
                .await;
                let _ = reply.send(result);
            }
            Message::Discover(id, kind, phase, reply) => {
                let result = self.engine.snapshot(id).and_then(|t| {
                    if t.protocol != kind.protocol()
                        || t.selected_size.is_none() != (phase == super::SourcePhase::Magnet)
                    {
                        return Err(Error::Conflict);
                    }
                    if t.deleting {
                        return Err(Error::Deleting);
                    }
                    if t.paused || self.scheduler.gates.blocked(t.protocol) {
                        return Err(Error::Paused);
                    }
                    if self.binding(id) {
                        return Err(Error::Draining);
                    }
                    if kind == crate::network::DiscoveryKind::Ed2kQueue {
                        self.engine.check_channel(id, crate::Direction::Download)?;
                    }
                    Ok(self.network.discover(id, kind))
                });
                let _ = reply.send(result);
            }
            Message::Register(id, phase, spec, kind, reply) => {
                let result = self.engine.snapshot(id).and_then(|t| {
                    let pending = t.protocol == crate::Protocol::Bt && t.selected_size.is_none();
                    if pending && spec.invitation.is_some() {
                        return Err(Error::Unsupported);
                    }
                    if t.deleting {
                        return Err(Error::Deleting);
                    }
                    if pending != (phase == super::SourcePhase::Magnet) {
                        return Err(Error::Conflict);
                    }
                    // 已提交绑定时不再放入新的解析连接，避免持续重拨使绑定一直等不到收尾。
                    if pending && self.binding(id) {
                        return Err(Error::Draining);
                    }
                    Ok(self.network.register(
                        id,
                        t.protocol,
                        *spec,
                        phase == super::SourcePhase::PrivateTracker,
                        kind,
                    ))
                });
                let _ = reply.send(result);
            }
            Message::Channel(source, direction, download, reply) => {
                let result = self
                    .engine
                    .check_channel(source.task(), direction)
                    .and_then(|protocol| {
                        if protocol == crate::Protocol::Bt && self.binding(source.task()) {
                            return Err(Error::Draining);
                        }
                        if self.scheduler.gates.blocked(protocol) {
                            return Err(Error::Paused);
                        }
                        Ok(self.network.claim(source, direction, download.as_ref()))
                    });
                let _ = reply.send(result);
            }
            Message::Unit(lease, unit, reply) => {
                let result = async {
                    let id = lease.run.task_id();
                    let range = unit.range.clone();
                    let protocol = self.engine.check_checkpoint(&lease.run, &range)?;
                    self.database(Change::Stable, move |db| {
                        crate::storage::with_task(id, || db.store_unit(id, *unit))
                    })
                    .await?;
                    let first = self.engine.synced(&lease.run, range)?;
                    if protocol == crate::Protocol::Ed2k {
                        self.reconcile_ed2k(Some(id));
                    } else if first && protocol == crate::Protocol::Bt {
                        self.network.wake_discovery();
                    }
                    Ok(())
                }
                .await;
                let _ = reply.send(result);
            }
            Message::Units(id, reply) => {
                let result = async {
                    // 数据库中保留的待复核证据不能作为协议位图提供给其他节点。
                    if self.engine.recovery_blocked(id)? {
                        return Ok(Vec::new());
                    }
                    self.database(Change::Stable, move |db| db.units(id)).await
                }
                .await;
                let _ = reply.send(result);
            }
            Message::Changed(lease, reply) => {
                let id = lease.run.task_id();
                let result = async {
                    let old = lease.run.managed.as_ref().ok_or(Error::Stale)?;
                    if !old.revoked()
                        || !self
                            .engine
                            .current_disk(id)
                            .is_some_and(|d| std::sync::Arc::ptr_eq(d, old))
                    {
                        return Err(Error::Stale);
                    }
                    if old.manifest.cross_file.is_none() {
                        return self.invalidate(id).await;
                    }
                    // 同一旧磁盘上可能同时有多个延迟回执。只让第一个触发重建，保留独立片证据。
                    let saved = self.saved(id)?;
                    self.engine.invalidate_file(id)?;
                    self.network.stop(Target::Task(id), false);
                    let recovered = self
                        .database(Change::State(Target::Task(id)), move |db| {
                            db.repair_layout(saved)
                        })
                        .await?;
                    self.engine.end_selection(id, Some(recovered))
                }
                .await;
                self.refresh_service();
                let _ = reply.send(result);
            }
            Message::End(lease, end, reply) => {
                let result = async {
                    self.engine.finish_managed(&lease.run, end)?;
                    self.refresh_service();
                    let state = self.saved(lease.run.task_id())?;
                    self.database(Change::State(Target::Task(state.id)), move |db| {
                        db.save(&[state])
                    })
                    .await
                }
                .await;
                let _ = reply.send(result);
                if matches!(result, Err(Error::Storage | Error::InvalidStore)) {
                    return result;
                }
            }
            Message::Online(online, reply) => {
                if let Err(error) = self.network.online(online) {
                    let _ = reply.send(Err(match error {
                        crate::network::NetworkError::Control(e) => e,
                        _ => Error::Closed,
                    }));
                    return Ok(());
                }
                if self.online && !online {
                    // 断网同样撤销 DNS 和窗口等待中的 HTTP 探测。
                    self.engine.interrupt(Some(crate::Protocol::Http));
                }
                self.online = online;
                self.refresh_service();
                self.updates.send_replace(());
                let _ = reply.send(Ok(()));
            }
            Message::Submit(command, reply) => {
                // Peer 编号只属于本次运行，不得写进可重放的操作日志。
                if matches!(
                    command,
                    Command::SetLimit {
                        scope: crate::Scope::Peer(..),
                        ..
                    }
                ) {
                    let _ = reply.send(Err(Error::Unsupported));
                    return Ok(());
                }
                if self.pending.len() >= self.bound {
                    let _ = reply.send(Err(Error::Busy));
                    return Ok(());
                }
                let assigned = if self.store.is_some() {
                    let cmd = command.clone();
                    match self
                        .database(Change::Stable, move |db| db.accept(&cmd))
                        .await
                    {
                        Ok(id) => Some(id),
                        Err(error) => {
                            let _ = reply.send(Err(error));
                            return Ok(());
                        }
                    }
                } else {
                    None
                };
                let receipt = self.journal.begin(command.clone(), assigned);
                if let Ok(r) = &receipt {
                    self.pending.push_back(Pending {
                        id: r.id(),
                        command,
                        started: false,
                        verification: None,
                        cleanup: None,
                    });
                }
                let _ = reply.send(receipt);
            }
            Message::Ready(request) => self.scheduler.enqueue(&self.engine, request),
            Message::Verified(lease, range, reply) => {
                let _ = reply.send(self.engine.verified(&lease.run, range));
            }
            Message::Checkpoint(lease, synced, reply) => {
                let result = async {
                    let id = lease.run.task_id();
                    let range = synced.block.range.clone();
                    if self.engine.check_checkpoint(&lease.run, &range)?
                        != synced.block.evidence.protocol()?
                    {
                        return Err(Error::InvalidInput);
                    }
                    self.database(Change::Stable, move |db| db.checkpoint(id, *synced))
                        .await?;
                    self.engine.synced(&lease.run, range).map(|_| ())
                }
                .await;
                let _ = reply.send(result);
            }
            Message::Checkpoints(id, reply) => {
                let result = async {
                    if self.engine.recovery_blocked(id)? {
                        return Ok(Vec::new());
                    }
                    self.database(Change::Stable, move |db| db.checkpoints(id))
                        .await
                }
                .await;
                let _ = reply.send(result);
            }
            Message::Prepare(lease, reply) => {
                let id = lease.run.task_id();
                let result = async {
                    let snapshot = self.engine.snapshot(id).map_err(|_| Error::Stale)?;
                    self.engine
                        .check_checkpoint(&lease.run, &(0..snapshot.size))?;
                    if snapshot.recoverable != snapshot.size {
                        return Err(Error::NotVerified);
                    }
                    self.database(Change::Stable, move |db| db.verification(id, snapshot.size))
                        .await
                }
                .await;
                let _ = reply.send(result);
            }
            Message::Complete(lease, checked, reply) => {
                let id = lease.run.task_id();
                let result = async {
                    if let Some(file) = checked {
                        let size = self.engine.snapshot(id).map_err(|_| Error::Stale)?.size;
                        self.engine.check_checkpoint(&lease.run, &(0..size))?;
                        let verification = file.and_then(|file| file.validate());
                        if verification == Err(Error::FileChanged) {
                            self.invalidate(id).await?;
                        }
                        verification?;
                    }
                    self.engine.complete(&lease.run)?;
                    self.refresh_service();
                    if self.store.is_some() {
                        let task = self.saved(id)?;
                        self.database(Change::State(Target::Task(id)), move |db| db.save(&[task]))
                            .await?;
                    }
                    Ok(())
                }
                .await;
                let _ = reply.send(result);
                if matches!(result, Err(Error::Storage | Error::InvalidStore)) {
                    return result;
                }
            }
            Message::Close | Message::Shutdown(_) => return Err(Error::Closed),
        }
        Ok(())
    }
}
