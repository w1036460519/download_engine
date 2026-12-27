//! 把控制器状态转换为短事务，数据库写入成功后才发布终态。
use super::{Change, Command, Error, Outcome, Pending, Target, TaskId, Worker};
use crate::storage::{Commit, Recovery, Settings, Store, TaskState};
use tokio::sync::oneshot;

impl Worker {
    pub(super) fn in_background<T: Send + 'static>(
        &self,
        job: impl FnOnce() -> Result<T, Error> + Send + 'static,
    ) -> oneshot::Receiver<Result<T, Error>> {
        let (tx, rx) = oneshot::channel();
        let slots = self.sync_slots.clone();
        let changed = self.changed.clone();
        tokio::spawn(async move {
            let result = async {
                let permit = slots.acquire_owned().await.map_err(|_| Error::Closed)?;
                tokio::task::spawn_blocking(move || {
                    let _permit = permit;
                    job()
                })
                .await
                .map_err(|_| Error::Storage)?
            }
            .await;
            let _ = tx.send(result);
            changed.notify_one();
        });
        rx
    }

    pub(crate) fn recover(&mut self, store: Store, mut recovered: Recovery) -> Result<(), Error> {
        self.store = Some(store);
        self.engine
            .set_global_sharing(!recovered.settings.sharing_disabled);
        self.scheduler.gates.all = recovered.settings.paused;
        self.scheduler.gates.protocols = recovered.settings.protocols;
        if let Some(slots) = recovered.settings.slots {
            self.scheduler.slots = slots;
            self.slots_set = true;
        }
        for (id, key, row) in recovered.archived {
            self.engine.index_completed(id, key, row)?;
        }
        for task in recovered.tasks {
            let id = task.state.id;
            let priority = task.state.priority;
            let uploaded = task.state.uploaded;
            if let Some(data) = recovered.metrics.remove(&id) {
                self.metrics.restore(id, data, uploaded, 0);
            } else if uploaded != 0 {
                self.metrics.restore(id, Default::default(), uploaded, 0);
            }
            self.engine.restore(task)?;
            self.scheduler.priority.insert(id, priority);
            self.engine.bandwidth().priority(id, priority);
        }
        self.restore_limits(recovered.limits)
    }

    /// 仅恢复需要执行的命令或分享任务。列表、事件、媒体和详情均不调用此方法。
    pub(super) async fn activate(&mut self, id: TaskId) -> Result<(), Error> {
        if !self.engine.archived.contains_key(&id) {
            return Ok(());
        }
        if self.engine.snapshot(id)?.deleting {
            return Err(Error::Deleting);
        }
        let (task, metrics) = self
            .database(Change::Stable, move |db| {
                let state = db.stored_state(id)?;
                let metrics = db.stored_metrics(id)?;
                Ok((db.task_snapshot(state, false)?, metrics))
            })
            .await?;
        let priority = task.state.priority;
        let uploaded = task.state.uploaded;
        self.engine.activate(task)?;
        self.scheduler.priority.insert(id, priority);
        self.engine.bandwidth().priority(id, priority);
        let downloaded = self
            .engine
            .bandwidth()
            .usage(crate::Scope::Task(id, crate::Direction::Download))
            .transferred;
        self.metrics.restore(id, metrics, uploaded, downloaded);
        Ok(())
    }

    /// 正常退出时先等操作收尾，再结算不足一个采样周期的正文。
    pub(super) async fn flush_before_exit(&mut self) -> Result<(), Error> {
        while !self.pending.is_empty() {
            self.advance_commands().await?;
            if !self.pending.is_empty() {
                self.changed.notified().await;
            }
        }
        self.metrics.stop(&self.engine, Target::All)?;
        self.flush().await
    }

    pub(super) fn saved(&self, id: TaskId) -> Result<TaskState, Error> {
        self.engine.save_task(
            id,
            self.scheduler
                .priority
                .get(&id)
                .copied()
                .unwrap_or_default(),
        )
    }

    fn changed_uploads(&self) -> Result<Vec<TaskState>, Error> {
        self.engine
            .changed_uploads()
            .into_iter()
            .map(|id| self.saved(id))
            .collect()
    }

    /// 写库只消费已采样的结果，不在 5 秒边界打断当前测速窗口。
    pub(super) async fn flush_metrics(&mut self) -> Result<(), Error> {
        let changed = self.metrics.changes();
        if !changed.is_empty() {
            self.database(Change::Stable, move |db| db.save_metrics(&changed))
                .await?;
            self.metrics.saved();
        }
        Ok(())
    }

    pub(super) async fn flush(&mut self) -> Result<(), Error> {
        if self.store.is_some() {
            let tasks = self.changed_uploads()?;
            // 即使没有上传流量，可分享时长也会独立增长。
            for state in &tasks {
                self.metrics.refresh(&self.engine, state.id)?;
            }
            self.flush_metrics().await?;
            if !tasks.is_empty() {
                self.database(Change::Stable, move |db| db.save(&tasks))
                    .await?;
            }
            if self.pending.is_empty() {
                for id in self.engine.ids() {
                    let view = self.task_view(id)?;
                    if self.engine.release_completed(id, view) {
                        self.metrics.remove(id);
                        self.scheduler.priority.remove(&id);
                    }
                }
            }
        }
        Ok(())
    }

    pub(super) async fn persist(
        &mut self,
        p: &mut Pending,
        result: Result<Outcome, Error>,
    ) -> Result<(), Error> {
        if result.is_ok() {
            match p.command {
                Command::Pause(target) => self.metrics.stop(&self.engine, target)?,
                Command::Sharing(id, false) | Command::Policy(id, _)
                    if !self.engine.archived.contains_key(&id) =>
                {
                    self.metrics.refresh(&self.engine, id)?
                }
                Command::GlobalSharing(false) => self.metrics.refresh_active(&self.engine)?,
                Command::ReplaceBt(id) | Command::Remove(id) | Command::Purge(id) => {
                    self.metrics.remove(id)
                }
                _ => {}
            }
        }
        if self.store.is_none() {
            return Ok(());
        };
        let mut commit = Commit {
            reused: std::mem::take(&mut p.reused),
            id: p.id,
            result,
            tasks: Vec::new(),
            remove: None,
            settings: None,
            limit: None,
        };
        let mut archived_edit = None;
        if let Ok(outcome) = result {
            match (&p.command, outcome) {
                (_, Outcome::Added(id)) => commit.tasks.push(self.saved(id)?),
                (Command::ReplaceBt(id) | Command::Remove(id) | Command::Purge(id), _) => {
                    commit.remove = Some(*id)
                }
                (Command::SetLimit { scope, limit, .. }, _) => {
                    commit.limit = Some((*scope, *limit))
                }
                (
                    Command::Pause(Target::All | Target::Protocol(_))
                    | Command::Resume(Target::All | Target::Protocol(_))
                    | Command::GlobalSharing(_)
                    | Command::SetSlots(_),
                    _,
                ) => {
                    commit.settings = Some(Settings {
                        sharing_disabled: !self.engine.global_sharing(),
                        paused: self.scheduler.gates.all,
                        protocols: self.scheduler.gates.protocols.clone(),
                        slots: match p.command {
                            Command::SetSlots(slots) => Some(slots),
                            _ => self.slots_set.then_some(self.scheduler.slots),
                        },
                    });
                    if matches!(p.command, Command::GlobalSharing(false)) {
                        // 返回关闭回执前一并保存上传量与服务时间，避免强制退出后退回到上次定时保存。
                        commit.tasks = self.changed_uploads()?;
                    } else if matches!(p.command, Command::Pause(_)) {
                        for id in self.engine.ids() {
                            let state = self.saved(id)?;
                            if p.command
                                .target()
                                .is_some_and(|t| t.matches(id, state.key.protocol))
                            {
                                commit.tasks.push(state);
                            }
                        }
                    }
                }
                _ => {
                    if let Some(Target::Task(id)) = p.command.target() {
                        if let Some(row) = self.engine.archived.get(&id) {
                            archived_edit = Some((id, row.view));
                        } else {
                            commit.tasks.push(self.saved(id)?);
                        }
                    }
                }
            }
        }
        for state in &commit.tasks {
            self.metrics.refresh(&self.engine, state.id)?;
        }
        let change = match (result, commit.remove) {
            (Ok(Outcome::Added(id)), _) | (_, Some(id)) => Change::Membership(id),
            _ if matches!(p.command, Command::SetLimit { .. }) => Change::Stable,
            _ => p.command.target().map_or(Change::Stable, Change::State),
        };
        self.database(change, move |db| {
            if let Some((id, view)) = archived_edit {
                let mut state = db.stored_state(id)?;
                state.priority = view.priority;
                state.paused = view.task.paused;
                state.manual_stop = view.task.manual_stop;
                state.policy = view.task.policy;
                commit.tasks.push(state);
            }
            db.finish(commit)
        })
        .await?;
        if result.is_ok() && matches!(p.command, Command::Pause(_)) {
            self.flush_metrics().await?;
        }
        Ok(())
    }
}
