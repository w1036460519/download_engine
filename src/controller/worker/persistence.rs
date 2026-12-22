//! 把控制器状态转换为短事务，数据库写入成功后才发布终态。
use super::{Change, Command, Error, Outcome, Pending, Target, TaskId, Worker};
use crate::storage::{Commit, Recovery, Settings, Store, TaskState};
use tokio::sync::oneshot;

impl Worker {
    pub(super) async fn invalidate(&mut self, id: TaskId) -> Result<(), Error> {
        self.engine.invalidate_file(id)?;
        let task = self.saved(id)?;
        self.database(Change::State(Target::Task(id)), move |db| db.revoke(&task))
            .await?;
        // 文件已变更，后续完成命令会失败，不能依赖其成功通知更新进度。
        self.engine.events.publish();
        Ok(())
    }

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
        self.restore_limits(recovered.limits)?;
        for record in recovered.records {
            self.journal
                .begin(record.command.clone(), Some(record.id))?;
            if let Some(outcome) = record.outcome {
                self.journal.finish(record.id, outcome);
            } else {
                // 受理记录可能早于 purging 标志提交，等待期间也不能重新授权。
                if let Command::Purge(id) = record.command
                    && self.engine.snapshot(id).is_ok()
                {
                    self.engine.begin_removal(id, true)?;
                }
                let queue = if record.command.touches_outputs() {
                    &mut self.deferred
                } else {
                    &mut self.pending
                };
                queue.push_back(Pending {
                    id: record.id,
                    command: record.command,
                    initial_policy: record.initial_policy,
                    recovered: true,
                    started: false,
                    verification: None,
                    cleanup: None,
                });
            }
        }
        self.drain_pending().await
    }

    /// 按任务隔离中断的文件命令。只有调度该任务、接续原回执或新的相关文件操作才唤醒。
    pub(super) fn activate_deferred(&mut self, matches: impl Fn(&Pending) -> bool) -> bool {
        let before = self.deferred.len();
        for _ in 0..before {
            let Some(p) = self.deferred.pop_front() else {
                break;
            };
            if matches(&p) {
                self.pending.push_back(p);
            } else {
                self.deferred.push_back(p);
            }
        }
        self.deferred.len() != before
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
        p: &Pending,
        result: Result<Outcome, Error>,
    ) -> Result<(), Error> {
        if self.store.is_none() {
            return Ok(());
        };
        let mut commit = Commit {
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
                (Command::Remove(id) | Command::Purge(id), _) => commit.remove = Some(*id),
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
        let change = match (result, commit.remove) {
            (Ok(Outcome::Added(id)), _) | (_, Some(id)) => Change::Membership(id),
            _ if matches!(p.command, Command::SetLimit { .. }) => Change::Stable,
            _ => p.command.target().map_or(Change::Stable, Change::State),
        };
        self.database(change, move |db| db.finish(commit)).await
    }
}
