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
mod prepare;
mod queries;
use queries::Change;

struct Pending {
    reused: Vec<crate::storage::Unit>,
    cleanup: Option<tokio::sync::oneshot::Receiver<Result<(), Error>>>,
    id: OperationId,
    command: Command,
    initial_policy: Option<crate::SharePolicy>,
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
            Self::GlobalSharing(_) => Some(Target::All),
            Self::Pause(scope) | Self::Resume(scope) => Some(*scope),
            Self::BindMagnet { task, .. }
            | Self::SelectBt { task, .. }
            | Self::ReplaceBt(task)
            | Self::Remove(task)
            | Self::Purge(task)
            | Self::Sharing(task, _)
            | Self::Policy(task, _)
            | Self::Priority(task, _) => Some(Target::Task(*task)),
        }
    }
}

pub(super) struct Worker {
    metrics: super::metrics::Samples,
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
            metrics: Default::default(),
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
        let expired = self
            .deadline
            .is_some_and(|at| at <= tokio::time::Instant::now());
        self.deadline =
            self.engine
                .service_deadline(self.online, self.scheduler.slots.uploads != 0, |p| {
                    self.scheduler.gates.blocked(p)
                });
        if expired {
            // 分享时间到期时即使没有最后一个上传请求，也要通知宿主。
            self.engine.events.publish();
        }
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
            // 暂停保留的连接要等到调度准备完成才恢复，期间仍保持暂停。
            if self.engine.needs_prepare(id) {
                return Err(Error::Paused);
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
            let period = Duration::from_secs(5);
            let mut timer = tokio::time::interval_at(tokio::time::Instant::now() + period, period);
            timer.set_missed_tick_behavior(tokio::time::MissedTickBehavior::Skip);
            timer
        });
        let result = loop {
            let deadline = self.deadline;
            let sample = self.metrics.deadline();
            let inbound = self.network.admission_deadline();
            tokio::select! {
                _ = async { if let Some(at) = sample { tokio::time::sleep_until(at).await; } }, if sample.is_some() => {
                    if let Err(error) = self.metrics.tick(&self.engine) { break Err(error); }
                }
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
            if self.scheduler.reap(|id| {
                // 最后一次写入达到分享倍率时，驱动可能先看到 Stopping。
                // 上传凭证释放后再通知一次，普通上传结束仍只发布进度变化。
                if self
                    .engine
                    .snapshot(id)
                    .is_ok_and(|s| s.share == crate::Share::TargetReached)
                {
                    self.updates.send_replace(());
                }
            }) {
                self.engine.events.publish();
            }
            if let Err(error) = self.advance_commands().await {
                break Err(error);
            }
            while let Some(id) = self.scheduler.dispatch(&mut self.engine, &mut self.metrics) {
                if let Err(error) = self.prepare_task(id).await {
                    self.scheduler.fail_waiters(id, error);
                }
            }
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
            self.flush_before_exit().await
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
            Message::FindAdded(key, layout, reply) => {
                // 走单写者队列，等已受理的创建事务退出后再读取，不分配新的操作号。
                if let Some(id) = self.engine.archived_id(&key) {
                    let result = self
                        .database(Change::Stable, move |db| {
                            let state = db.stored_state(id)?;
                            if let Some(layout) = layout {
                                if state.manifest.as_ref().map(|m| &m.layout) != Some(&layout) {
                                    return Err(Error::Conflict);
                                }
                            } else if !crate::integrity::magnet_key(&key) {
                                return Err(Error::InvalidInput);
                            }
                            Ok(Some(id))
                        })
                        .await;
                    let _ = reply.send(result);
                    return Ok(());
                }
                let result = match layout {
                    Some(layout) => self.engine.duplicate(&key, Some(&layout)),
                    None => self.engine.magnet_id(&key),
                };
                let _ = reply.send(result);
            }
            Message::OwnedPaths(paths, reply) => {
                let owned = crate::storage::owned_paths(&self.engine, &paths);
                let result = if self.engine.archived.is_empty() {
                    Ok(owned)
                } else {
                    self.database(Change::Stable, move |db| db.check_owned(paths, owned))
                        .await
                };
                let _ = reply.send(result);
            }
            Message::SingleOutput(id, protocol, reply) => {
                let result = if let Some(row) = self.engine.archived.get(&id) {
                    if row.view.task.protocol != protocol {
                        Err(Error::Unsupported)
                    } else {
                        self.database(Change::Stable, move |db| db.first_output(id))
                            .await
                    }
                } else {
                    self.engine.single_output(id, protocol)
                };
                let _ = reply.send(result);
            }
            Message::CheckHttp(id, fingerprint, reply) => {
                if let Some(row) = self.engine.archived.get(&id) {
                    let protocol = row.view.task.protocol;
                    let result = self
                        .database(Change::Stable, move |db| {
                            if protocol != crate::Protocol::Http
                                || db.stored_state(id)?.key.fingerprint != fingerprint
                            {
                                return Err(Error::InvalidInput);
                            }
                            Ok(())
                        })
                        .await;
                    let _ = reply.send(result);
                    return Ok(());
                }
                let _ = reply.send(self.engine.check_http(id, &fingerprint));
            }
            Message::CheckP2pSource(id, key, layout, reply) => {
                if let Err(e) = self.activate(id).await {
                    let _ = reply.send(Err(e));
                    return Ok(());
                }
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
                    } else if let Some(layout) = layout {
                        self.engine.match_ed2k(id, &key, layout)?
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
            Message::PrepareTask(id, reply) => {
                if !reply.is_closed() {
                    let result = self.prepare_task(id).await;
                    let _ = reply.send(result);
                }
            }
            Message::HttpProbe(id, fingerprint, reply) => {
                let result = async {
                    if self.scheduler.gates.blocked(crate::Protocol::Http) || !self.online {
                        return Err(Error::Paused);
                    }
                    self.engine.check_http(id, &fingerprint)?;
                    self.prepare_task(id).await?;
                    let run = self.engine.http_probe(id, &fingerprint)?;
                    self.scheduler.probe(run)
                }
                .await;
                if result.is_ok() {
                    self.engine.events.publish();
                }
                let _ = reply.send(result);
            }
            Message::HttpLayout(id, reply) => {
                if let Some(row) = self.engine.archived.get(&id).copied() {
                    let result = self
                        .database(Change::Stable, move |db| {
                            if row.view.task.protocol != crate::Protocol::Http {
                                return Err(Error::Unsupported);
                            }
                            let mut layout = db.load_http(id, row.view.task.size)?;
                            if let Some(plan) = &mut layout {
                                for p in &mut plan.pieces {
                                    p.next = p.end;
                                    p.written = p.end;
                                }
                            }
                            Ok(layout)
                        })
                        .await;
                    let _ = reply.send(result);
                    return Ok(());
                }
                let layout = self
                    .engine
                    .current_disk(id)
                    .ok_or(Error::Missing)
                    .and_then(|disk| disk.http_layout());
                let _ = reply.send(layout);
            }
            Message::HttpCheckpoint(lease, reply) => {
                let id = lease.run.task_id();
                let result = async {
                    let disk = self.engine.current_disk(id).ok_or(Error::Stale)?;
                    if !lease
                        .run
                        .managed
                        .as_ref()
                        .is_some_and(|d| Arc::ptr_eq(d, disk))
                    {
                        return Err(Error::Stale);
                    }
                    if !self.engine.snapshot(id)?.deleting
                        && let Some(layout) = disk.http_layout()?
                    {
                        let saved = self
                            .database(Change::Stable, move |db| {
                                db.save_http(id, &layout)?;
                                Ok(layout)
                            })
                            .await?;
                        self.engine.accept_http(id, &saved)?;
                    }
                    Ok(())
                }
                .await;
                let _ = reply.send(result);
            }
            Message::HttpBody(lease, restart, length, reply) => {
                let result = async {
                    self.engine.begin_http_body(&lease.run, restart, length)?;
                    if restart {
                        let task = self.saved(lease.run.task_id())?;
                        self.database(Change::State(Target::Task(task.id)), move |db| {
                            db.revoke(&task)
                        })
                        .await?;
                    }
                    self.engine.events.publish();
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
            Message::StoredMetrics(id, reply) => {
                let result = if let Some(row) = self.engine.archived.get(&id).copied() {
                    self.database(Change::Stable, move |db| {
                        let mut data = db.stored_metrics(id)?;
                        let task = row.view.task;
                        data.total_upload = task.uploaded;
                        data.total_done = task.recoverable;
                        data.selected_size = task.selected_size;
                        data.total_size.get_or_insert(task.size);
                        data.share_duration_ms = task.served.as_millis() as u64;
                        Ok(data)
                    })
                    .await
                } else {
                    self.metrics.view(&self.engine, id)
                };
                let _ = reply.send(result);
            }
            Message::SavedAnnounce(id, reply) => {
                let result = async {
                    let task = self.engine.snapshot(id)?;
                    if task.protocol != crate::Protocol::Bt || task.deleting {
                        return Err(Error::Conflict);
                    }
                    self.database(Change::Stable, move |db| db.saved_announce(id))
                        .await
                }
                .await;
                let _ = reply.send(result);
            }
            Message::TaskResume(id, data, reply) => {
                let writing = data.is_some();
                let result = async {
                    let task = self.engine.snapshot(id)?;
                    if task.protocol != crate::Protocol::Bt || task.deleting {
                        return Err(Error::Conflict);
                    }
                    self.database(Change::Stable, move |db| db.task_resume(id, data))
                        .await
                }
                .await;
                if writing && result.is_ok() {
                    self.engine.events.publish();
                }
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
                    let protocol = self.engine.check_unit_range(&lease.run, &range)?;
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
                        return Ok(Box::new(std::iter::empty()) as crate::storage::RestoredUnits);
                    }
                    if let Some(disk) = self.engine.current_disk(id)
                        && let Some(layout) = disk.http_layout()?
                    {
                        let units: Vec<_> = layout.units().collect();
                        return Ok(
                            Box::new(units.into_iter().map(Ok)) as crate::storage::RestoredUnits
                        );
                    }
                    let snapshot = if self.engine.needs_prepare(id) {
                        self.engine.current_disk(id).cloned()
                    } else {
                        None
                    };
                    self.database(Change::Stable, move |db| {
                        if let Some(disk) = snapshot
                            && let Some(units) = disk.snapshot_units()?
                        {
                            return Ok(units);
                        }
                        db.restored_units(id, None)
                    })
                    .await
                }
                .await;
                let _ = reply.send(result);
            }
            Message::End(lease, end, reply) => {
                let result = async {
                    self.engine.finish_managed(&lease.run, end)?;
                    self.refresh_service();
                    let state = self.saved(lease.run.task_id())?;
                    self.metrics.refresh(&self.engine, state.id)?;
                    self.database(Change::State(Target::Task(state.id)), move |db| {
                        db.save(&[state])
                    })
                    .await?;
                    self.flush_metrics().await?;
                    self.engine.events.publish();
                    Ok(())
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
                let changed = self.online != online;
                self.online = online;
                self.refresh_service();
                self.updates.send_replace(());
                if changed {
                    self.engine.events.publish();
                }
                let _ = reply.send(Ok(()));
            }
            Message::CachedMetadata(hashes, reply) => {
                let result = self
                    .database(Change::Stable, move |db| db.cached_metadata(hashes))
                    .await;
                let _ = reply.send(result);
            }
            Message::RememberMetadata(id, identity, bytes, reply) => {
                let result = async {
                    let task = self.engine.snapshot(id)?;
                    if task.protocol != crate::Protocol::Bt || task.deleting {
                        return Err(Error::Conflict);
                    }
                    self.database(Change::Stable, move |db| {
                        db.remember_selected(bytes, identity)
                    })
                    .await
                }
                .await;
                let _ = reply.send(result);
            }
            Message::MediaAvailable(id, path, offset, reply) => {
                let result = if self.engine.archived.contains_key(&id) {
                    self.database(Change::Stable, move |db| {
                        db.archived_media(id, &path, offset)
                    })
                    .await
                } else {
                    self.engine.media_available(id, &path, offset)
                };
                let _ = reply.send(result);
            }
            Message::BtOutputs(id, detail, reply) => {
                let result = if let Some(row) = self.engine.archived.get(&id).copied() {
                    self.database(Change::Stable, move |db| db.completed_files(id, row))
                        .await
                } else {
                    super::BtOutputs::snapshot(&self.engine, id, detail)
                };
                let _ = reply.send(result);
            }
            Message::RegisterDirectories(id, paths, reply) => {
                let result = async {
                    let disk = self
                        .engine
                        .current_disk(id)
                        .cloned()
                        .ok_or(Error::Missing)?;
                    self.database(Change::Stable, move |db| {
                        db.register_directories(id, &disk.manifest, paths)
                    })
                    .await
                }
                .await;
                let _ = reply.send(result);
            }
            Message::FindImport(request, reply) => {
                let result = self
                    .database(Change::Stable, move |db| db.find_import(&request))
                    .await;
                let _ = reply.send(result);
            }
            Message::FindBtHash(hashes, reply) => {
                let result = self
                    .database(Change::Stable, move |db| db.find_bt_hash(hashes))
                    .await;
                let _ = reply.send(result);
            }
            Message::RestoreImport(id, request, reply) => {
                let result = self
                    .database(Change::Stable, move |db| db.restore_import(id, &request))
                    .await;
                let _ = reply.send(result);
            }
            Message::GetConfig(key, reply) => {
                let result = self
                    .database(Change::Stable, move |db| db.get_config(&key))
                    .await;
                let _ = reply.send(result);
            }
            Message::SetConfig(key, value, reply) => {
                let result = self
                    .database(Change::Stable, move |db| db.set_config(&key, value))
                    .await;
                let _ = reply.send(result);
            }
            Message::ListInputs(ids, reply) => {
                let result = self
                    .database(Change::Stable, move |db| db.list_inputs(ids))
                    .await;
                let _ = reply.send(result);
            }
            Message::TaskInputs(id, reply) => {
                let result = self
                    .database(Change::Stable, move |db| db.task_inputs(id))
                    .await;
                let _ = reply.send(result);
            }
            Message::Submit(command, import, input, reply) => {
                // Peer 编号只属于本次运行，不保存对应的限速参数。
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
                let initial_policy = input.as_ref().and_then(|data| data.policy);
                if input.is_some() && self.store.is_none() {
                    let _ = reply.send(Err(Error::Unsupported));
                    return Ok(());
                }
                let assigned = if self.store.is_some() {
                    let cmd = command.clone();
                    match self
                        .database(Change::Stable, move |db| {
                            db.accept(&cmd, import.map(|i| *i), input)
                        })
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
                        reused: Vec::new(),
                        id: r.id(),
                        command,
                        initial_policy,
                        started: false,
                        cleanup: None,
                    });
                }
                let _ = reply.send(receipt);
            }
            Message::Ready(request) => self.scheduler.enqueue(&self.engine, request),
            Message::Verified(lease, range, reply) => {
                let _ = reply.send(self.engine.verified(&lease.run, range));
            }
            Message::Complete(lease, reply) => {
                let id = lease.run.task_id();
                let result = async {
                    self.engine.complete(&lease.run)?;
                    self.metrics.refresh(&self.engine, id)?;
                    self.refresh_service();
                    if self.store.is_some() {
                        let task = self.saved(id)?;
                        self.database(Change::State(Target::Task(id)), move |db| db.save(&[task]))
                            .await?;
                        self.flush_metrics().await?;
                    }
                    self.engine.events.publish();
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
