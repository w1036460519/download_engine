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
    pub(crate) async fn recover(&mut self, store: Store, recovered: Recovery) -> Result<(), Error> {
        self.metrics = store.call(|db| db.load_metrics()).await?;
        self.store = Some(store);
        self.engine
            .set_global_sharing(!recovered.settings.sharing_disabled);
        self.scheduler.gates.all = recovered.settings.paused;
        self.scheduler.gates.protocols = recovered.settings.protocols;
        if let Some(slots) = recovered.settings.slots {
            self.scheduler.slots = slots;
            self.slots_set = true;
        }
        for task in recovered.tasks {
            let id = task.state.id;
            let priority = task.state.priority;
            self.engine.restore(task)?;
            self.scheduler.priority.insert(id, priority);
            self.engine.bandwidth().priority(id, priority);
        }
        self.restore_limits(recovered.limits)
    }

    pub(super) async fn drain_pending(&mut self) -> Result<(), Error> {
        while !self.pending.is_empty() {
            self.advance_commands().await?;
            if !self.pending.is_empty() {
                self.changed.notified().await;
            }
        }
        Ok(())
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

    pub(super) async fn flush(&mut self) -> Result<(), Error> {
        if self.store.is_some() {
            for id in self.engine.ids() {
                self.metrics.sample(&self.engine, id)?;
            }
            let changed = self.metrics.take_changes();
            if !changed.is_empty() {
                self.database(Change::Stable, move |db| db.save_metrics(&changed))
                    .await?;
            }
            let tasks = self.changed_uploads()?;
            if !tasks.is_empty() {
                self.database(Change::Stable, move |db| db.save(&tasks))
                    .await?;
            }
        }
        Ok(())
    }

    pub(super) async fn persist(
        &mut self,
        p: &mut Pending,
        result: Result<Outcome, Error>,
    ) -> Result<(), Error> {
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
                        commit.tasks.push(self.saved(id)?);
                    }
                }
            }
        }
        if let Some(id) = commit.remove {
            self.metrics.remove(id);
        }
        for state in &commit.tasks {
            self.metrics.sample(&self.engine, state.id)?;
        }
        let change = match (result, commit.remove) {
            (Ok(Outcome::Added(id)), _) | (_, Some(id)) => Change::Membership(id),
            _ if matches!(p.command, Command::SetLimit { .. }) => Change::Stable,
            _ => p.command.target().map_or(Change::Stable, Change::State),
        };
        self.database(change, move |db| db.finish(commit)).await
    }
}
