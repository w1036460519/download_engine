//! 按目标串行推进命令。文件发布和清理在等待读写退出后移交阻塞工作线程。
use super::{Change, Command, Error, Outcome, Pending, Target, TaskId, Worker};
use std::collections::HashSet;

impl Worker {
    pub(super) async fn advance_commands(&mut self) -> Result<(), Error> {
        let mut blocked = HashSet::new();
        for _ in 0..self.pending.len() {
            let Some(mut p) = self.pending.pop_front() else {
                break;
            };
            let target = p.command.target();
            if target.is_some_and(|t| blocked.contains(&t)) {
                self.pending.push_back(p);
                continue;
            }
            let result = self.apply(&mut p).await;
            // 初始分享策略必须在建档事务和驱动激活前生效。重复提交不改变已有任务策略。
            if let Ok(Outcome::Added(id)) = result
                && id.1 == p.id.1
                && let Some(policy) = p.initial_policy
            {
                self.engine.set_policy(id, policy)?;
            }
            // 等待最后一份凭证或后台清理期间，查询也会驱动本循环。只在状态改变时唤醒发现会话。
            if !matches!(p.command, Command::SetLimit { .. } | Command::SetSlots(_))
                && (!p.started || result != Err(Error::Draining))
            {
                self.refresh_service();
            }
            if result == Err(Error::Draining) {
                if !p.started {
                    p.started = true;
                    self.journal.draining(p.id);
                    self.engine.events.publish();
                }
                if let Some(t) = target {
                    blocked.insert(t);
                }
                self.pending.push_back(p);
            } else {
                if result == Err(Error::Storage)
                    && let Command::Finalize(id, _) = p.command
                    && self.store.is_some()
                    && self
                        .database(Change::State(Target::Task(id)), move |db| {
                            db.has_pending_move(id)
                        })
                        .await
                        .unwrap_or(true)
                {
                    self.journal.unconfirmed(p.id, Error::Storage);
                    return Err(Error::Storage);
                }
                if let Err(error) = self.persist(&p, result).await {
                    self.journal.unconfirmed(p.id, error);
                    return Err(error);
                }
                if result.is_ok() {
                    if let Command::Remove(id) | Command::Purge(id) = p.command {
                        // 事务提交前保留任务身份与路径归属。控制器等待提交时不签发新凭证。
                        self.engine.finish_removal(id);
                        self.network.forget(id);
                        self.scheduler.forget(id);
                    }
                    self.publish_settings(p.id, &p.command);
                    self.updates.send_replace(());
                    self.engine.events.publish();
                }
                self.journal.finish(p.id, result);
            }
        }
        Ok(())
    }

    /// 暂停和删除共用停机屏障。撤销旧排队请求，等待网络、磁盘、上传与发布校验全部退出。
    fn drain_work(
        &mut self,
        target: Target,
        started: bool,
        network_busy: bool,
    ) -> Result<(), Error> {
        if !started {
            // 同一轮可能紧接着处理继续命令，不能让旧请求越过暂停。
            self.scheduler.prune(&self.engine);
        }
        if network_busy || self.scheduler.active(target, false) {
            return Err(Error::Draining);
        }
        if let Target::Task(id) = target {
            // 同一任务的命令串行执行，单任务只需核对最后的读写凭证。
            return self.engine.ensure_drained(id);
        }
        if self.pending.iter().any(|op| {
            matches!(op.command, Command::Finalize(id,_) if op.started &&
                self.engine.snapshot(id).is_ok_and(|s|target.matches(id,s.protocol)))
        }) {
            return Err(Error::Draining);
        }
        Ok(())
    }

    async fn apply(&mut self, pending: &mut Pending) -> Result<Outcome, Error> {
        let command = &pending.command;
        let started = pending.started;
        match *command {
            Command::PrepareMagnet { ref key, paused } => {
                self.store.as_ref().ok_or(Error::Unsupported)?;
                if let Some(id) = self.engine.magnet_id(key)? {
                    return Ok(Outcome::Added(id));
                }
                let id = TaskId(pending.id.0, pending.id.1);
                self.engine.add_with_id(key.clone(), 0, paused, Some(id))?;
                return Ok(Outcome::Added(id));
            }
            Command::BindMagnet {
                task,
                ref key,
                ref fingerprint,
                ref layout,
            } => {
                self.store.as_ref().ok_or(Error::Unsupported)?;
                if !self.engine.needs_binding(task, key, fingerprint, layout)? {
                    return Ok(Outcome::Added(task));
                }
                // 解析通道退出后才能建立正文布局，旧通道不得继承已确认的身份。
                if self.network.stop(Target::Task(task), false)
                    || self.scheduler.active(Target::Task(task), false)
                {
                    return Err(Error::Draining);
                }
                let op = pending.id;
                let key = key.clone();
                let fingerprint = fingerprint.clone();
                let layout = layout.clone();
                let disk = self
                    .database(Change::Stable, move |db| {
                        crate::storage::with_task(task, || {
                            db.create_layout(op, task, layout, &key, Some(fingerprint))
                        })
                    })
                    .await?;
                self.engine.attach(task, disk)?;
                self.network.forget(task);
                return Ok(Outcome::Added(task));
            }
            Command::AddLayout {
                ref key,
                ref layout,
                paused,
            } => {
                self.store.as_ref().ok_or(Error::Unsupported)?;
                if let Some(id) = self.engine.duplicate(key, Some(layout))? {
                    return Ok(Outcome::Added(id));
                }
                if key.fingerprint.is_empty()
                    || key.destination.is_empty()
                    || crate::integrity::magnet_key(key)
                {
                    return Err(Error::InvalidInput);
                }
                let layout = layout.clone();
                let layout_key = key.clone();
                let op = pending.id;
                let disk = self
                    .database(Change::Stable, move |db| {
                        let id = TaskId(op.0, op.1);
                        crate::storage::with_task(id, || {
                            db.create_layout(op, id, layout, &layout_key, None)
                        })
                    })
                    .await?;
                let id = TaskId(pending.id.0, pending.id.1);
                self.engine
                    .add_with_id(key.clone(), disk.manifest.length, paused, Some(id))?;
                self.engine.attach(id, disk)?;
                return Ok(Outcome::Added(id));
            }
            Command::Add {
                ref key,
                size,
                paused,
            } => {
                if crate::integrity::magnet_key(key) {
                    return Err(Error::InvalidInput);
                }
                self.engine.duplicate(key, None)?;
                return self
                    .engine
                    .add_with_id(
                        key.clone(),
                        size,
                        paused,
                        self.store
                            .as_ref()
                            .map(|_| TaskId(pending.id.0, pending.id.1)),
                    )
                    .map(Outcome::Added);
            }
            Command::SelectBt {
                task,
                expected,
                ref outputs,
            } => {
                if !started && let Some(expected) = expected {
                    let revision = self
                        .engine
                        .current_disk(task)
                        .ok_or(Error::Missing)?
                        .manifest
                        .layout_revision();
                    // 改选事务已提交但操作回执尚未落库时，回放同一操作只补回执。
                    if revision == Some(pending.id) {
                        return Ok(Outcome::Applied);
                    }
                    if revision != Some(expected) {
                        return Err(Error::Stale);
                    }
                }
                if !started && !self.engine.begin_selection(task, outputs)? {
                    return Ok(Outcome::Applied);
                }
                if self.network.stop(Target::Task(task), false)
                    || self.scheduler.active(Target::Task(task), false)
                {
                    return Err(Error::Draining);
                }
                // 显式改选需要现行账本，但仅查看清单或重复提交相同选择不会访问磁盘。
                if let Err(error) = self.prepare_files(task).await {
                    self.engine.end_selection(task, None)?;
                    return Err(error);
                }
                let state = self.saved(task)?;
                let previous = self
                    .engine
                    .current_disk(task)
                    .cloned()
                    .ok_or(Error::InvalidStore)?;
                let outputs = outputs.clone();
                let op = pending.id;
                let result = self
                    .database(Change::State(Target::Task(task)), move |db| {
                        db.reselect(op, state, &previous, outputs)
                    })
                    .await;
                let error = result.as_ref().err().copied();
                self.engine.end_selection(task, result.ok())?;
                self.changed.notify_one();
                if let Some(e) = error {
                    return Err(e);
                }
            }
            Command::Pause(target) => {
                // 先通知托管 Peer，随后撤销正文许可。等待首帧的会话可及时归还窗口。
                let draining = self.network.pause(target);
                if !started {
                    match target {
                        Target::All => {
                            self.scheduler.gates.all = true;
                            self.engine.interrupt(None);
                        }
                        Target::Protocol(p) => {
                            self.scheduler.gates.protocols.insert(p);
                            self.engine.interrupt(Some(p));
                        }
                        Target::Task(id) => self.engine.pause(id)?,
                    }
                }
                self.drain_work(target, started, draining)?;
            }
            Command::Resume(target) => match target {
                Target::All => self.scheduler.gates.all = false,
                Target::Protocol(protocol) => {
                    self.scheduler.gates.protocols.remove(&protocol);
                }
                Target::Task(id) => {
                    // 仅用户明确继续此任务才重试离线目录。全局恢复、换网和后台轮询不会反复探测。
                    if self.engine.directory_unavailable(id) {
                        let saved = self.saved(id)?;
                        let snapshot = self
                            .database(Change::State(target), move |db| {
                                db.task_snapshot(saved, false)
                            })
                            .await?;
                        self.engine.retry_directory(id, snapshot)?;
                    }
                    self.engine.resume(id)?;
                }
            },
            Command::Finalize(id, ref path) => {
                self.store.as_ref().ok_or(Error::Unsupported)?;
                if !started {
                    self.prepare_files(id).await?;
                    self.engine.begin_finalize(id)?;
                }
                if self.network.stop(Target::Task(id), false)
                    || self.scheduler.active(Target::Task(id), false)
                {
                    return Err(Error::Draining);
                }
                let result = if let Some(rx) = pending.verification.as_mut() {
                    match rx.try_recv() {
                        Ok(Ok(checked)) => {
                            let path = path.clone();
                            self.database(Change::State(Target::Task(id)), move |db| {
                                db.finalize(checked, path)
                            })
                            .await
                        }
                        Ok(Err(error)) => Err(error),
                        Err(tokio::sync::oneshot::error::TryRecvError::Empty) => {
                            return Err(Error::Draining);
                        }
                        Err(_) => Err(Error::Storage),
                    }
                } else {
                    let size = self.engine.snapshot(id)?.size;
                    match self
                        .database(Change::State(Target::Task(id)), move |db| {
                            db.verification(id, size)
                        })
                        .await
                    {
                        Ok(plan) => {
                            pending.verification = Some(self.in_background(move || {
                                crate::storage::with_task(id, || plan.check())
                            }));
                            return Err(Error::Draining);
                        }
                        Err(error) => Err(error),
                    }
                };
                self.engine
                    .end_finalize(id, result.as_ref().ok().cloned())?;
                self.changed.notify_one();
                if result == Err(Error::FileChanged) {
                    self.invalidate(id).await?;
                }
                result?;
            }
            Command::Purge(id) | Command::Remove(id) => {
                let purge = matches!(command, Command::Purge(_));
                if !started {
                    if purge && self.store.is_none() {
                        return Err(Error::Unsupported);
                    }
                    self.engine.begin_removal(id, purge)?;
                }
                if pending.cleanup.is_none() {
                    // 删除还要断开普通暂停允许保留的 BT 长连接，完成排空前不碰任何文件。
                    let target = Target::Task(id);
                    let draining = self.network.stop(target, false);
                    self.drain_work(target, started, draining)?;
                }
                if let Some(rx) = pending.cleanup.as_mut() {
                    match rx.try_recv() {
                        Ok(result) => result?,
                        Err(tokio::sync::oneshot::error::TryRecvError::Empty) => {
                            return Err(Error::Draining);
                        }
                        Err(_) => return Err(Error::Storage),
                    }
                } else if purge {
                    let state = self.saved(id)?;
                    let plan = self
                        .database(Change::State(Target::Task(id)), move |db| {
                            // 核对完整归属并保存已排空的清理意图，任一步失败均不启动文件清理。
                            let plan = db.cleanup(&state)?;
                            db.save(&[state])?;
                            Ok(plan)
                        })
                        .await;
                    let plan = match plan {
                        Ok(plan) => plan,
                        Err(error) => {
                            // 新命令还没有触碰文件，保留暂停并允许用户重试。中断的清除可能已删除部分文件。
                            if !pending.recovered {
                                self.engine.cancel_unstarted_removal(id)?;
                                // 命令返回错误，但任务已从删除中退回暂停，仍须刷新宿主视图。
                                self.engine.events.publish();
                            }
                            return Err(error);
                        }
                    };
                    // 即使控制器被中止，也不可让另一个实例在旧清理作业退出前重开任务库。
                    let owner = self.store.clone().ok_or(Error::Unsupported)?;
                    pending.cleanup = Some(self.in_background(move || {
                        let _owner = owner;
                        crate::storage::with_task(id, || plan.run());
                        Ok(())
                    }));
                    return Err(Error::Draining);
                }
            }
            Command::GlobalSharing(on) => {
                if !started {
                    self.engine.set_global_sharing(on);
                }
                if !on
                    && (self.network.stop(Target::All, true)
                        || self.scheduler.active(Target::All, true))
                {
                    return Err(Error::Draining);
                }
            }
            Command::Sharing(id, on) => {
                if !started {
                    self.engine.set_sharing(id, on)?;
                }
                if !on
                    && (self.network.stop(Target::Task(id), true)
                        || self.scheduler.active(Target::Task(id), true))
                {
                    return Err(Error::Draining);
                }
            }
            Command::Policy(id, policy) => {
                if !started {
                    self.engine.set_policy(id, policy)?;
                }
                let share = self.engine.snapshot(id)?.share;
                if share == crate::Share::Stopping
                    || (share == crate::Share::TargetReached
                        && self.network.stop(Target::Task(id), true))
                {
                    return Err(Error::Draining);
                }
            }
            Command::Priority(id, priority) => {
                if self.engine.snapshot(id)?.deleting {
                    return Err(Error::Deleting);
                }
                self.scheduler.priority.insert(id, priority);
                self.engine.bandwidth().priority(id, priority);
            }
            // 先提交配置与最终回执，再交给实际的调度器和限速器。
            Command::SetSlots(_) => {}
            Command::SetLimit {
                scope, expected, ..
            } => self.check_limit(scope, expected)?,
        }
        Ok(Outcome::Applied)
    }
}
