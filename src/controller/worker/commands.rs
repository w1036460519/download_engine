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
            if !matches!(p.command, Command::SetLimit { .. } | Command::SetSlots(_)) {
                self.refresh_service();
            }
            if result == Err(Error::Draining) {
                if !p.started {
                    p.started = true;
                    self.journal.draining(p.id);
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
                    self.publish_settings(p.id, &p.command);
                    self.updates.send_replace(());
                }
                self.journal.finish(p.id, result);
            }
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
            Command::SelectBt { task, ref outputs } => {
                if !started {
                    self.engine.begin_selection(task)?;
                }
                if self.network.stop(Target::Task(task), false)
                    || self.scheduler.active(Target::Task(task), false)
                {
                    return Err(Error::Draining);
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
                let checking = self.pending.iter().any(|op| {
                    matches!(op.command, Command::Finalize(id,_) if op.started &&
                        self.engine.snapshot(id).is_ok_and(|s|target.matches(id,s.protocol)))
                });
                if draining || self.scheduler.active(target, false) || checking {
                    return Err(Error::Draining);
                }
            }
            Command::Resume(target) => match target {
                Target::All => self.scheduler.gates.all = false,
                Target::Protocol(protocol) => {
                    self.scheduler.gates.protocols.remove(&protocol);
                }
                Target::Task(id) => self.engine.resume(id)?,
            },
            Command::Finalize(id, ref path) => {
                self.store.as_ref().ok_or(Error::Unsupported)?;
                if !started {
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
                if !purge && self.engine.purging(id) {
                    return Err(Error::Deleting);
                }
                if purge && !started {
                    self.store.as_ref().ok_or(Error::Unsupported)?;
                    self.engine.begin_purge(id)?;
                    let state = self.saved(id)?;
                    self.database(Change::State(Target::Task(id)), move |db| db.save(&[state]))
                        .await?;
                }
                if !purge {
                    self.engine.begin_remove(id)?;
                }
                if self.network.stop(Target::Task(id), false)
                    || self.scheduler.active(Target::Task(id), false)
                {
                    return Err(Error::Draining);
                }
                if let Some(rx) = pending.cleanup.as_mut() {
                    match rx.try_recv() {
                        Ok(result) => result?,
                        Err(tokio::sync::oneshot::error::TryRecvError::Empty) => {
                            return Err(Error::Draining);
                        }
                        Err(_) => return Err(Error::Storage),
                    }
                } else if purge || self.engine.has_parts(id) {
                    let state = self.saved(id)?;
                    let plan = self
                        .database(Change::State(Target::Task(id)), move |db| {
                            if purge {
                                db.cleanup(state)
                            } else {
                                db.cleanup_parts(state)
                            }
                        })
                        .await?;
                    // 即使控制器被中止，也不可让另一个实例在旧清理作业退出前重开任务库。
                    let owner = self.store.clone().ok_or(Error::Unsupported)?;
                    pending.cleanup = Some(self.in_background(move || {
                        let _owner = owner;
                        crate::storage::with_task(id, || plan.run())
                    }));
                    return Err(Error::Draining);
                }
                self.engine.remove(id)?;
                self.network.forget(id);
                self.scheduler.forget(id);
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
