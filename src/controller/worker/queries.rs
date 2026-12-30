//! 等待单写者事务时仍可查询稳定状态。不得在此处理修改任务、申请许可或读写磁盘的请求。
use super::super::management::Observation;
use super::{Query, Target, TaskId, TaskView, Worker};
use crate::{
    Direction, Error, Scope,
    controller::{Reply, SessionView},
    storage::Database,
};
use tokio::sync::watch;

/// 只有已经修改内存、尚未提交的范围需要延迟发布。
#[derive(Clone, Copy)]
pub(super) enum Change {
    Stable,             // 等待受理、读取数据库或落盘后才改变内存
    State(Target),      // 一项任务或一组暂停开关正在提交
    Membership(TaskId), // 任务集合也将改变
}

fn respond<T>(
    reply: Reply<Observation<T>>,
    needs_commit: bool,
    wait: impl FnOnce() -> watch::Receiver<()>,
    read: impl FnOnce() -> Result<T, Error>,
) {
    if !reply.is_closed() {
        let result = if needs_commit {
            Ok(Observation::Retry(wait()))
        } else {
            read().map(Observation::Current)
        };
        let _ = reply.send(result);
    }
}

impl Worker {
    pub(super) fn saved_history(&self, id: TaskId) -> bool {
        self.engine.archived.contains_key(&id)
            || (self.store.is_some() && self.engine.snapshot(id).is_ok_and(|s| s.paused))
    }

    pub(super) fn task_view(&self, id: TaskId) -> Result<TaskView, Error> {
        let task = self.engine.snapshot(id)?;
        if let Some(row) = self.engine.archived.get(&id) {
            return Ok(TaskView {
                task,
                global_paused: self.scheduler.gates.all,
                protocol_paused: self.scheduler.gates.protocols.contains(&task.protocol),
                ..row.view
            });
        }
        let mut rates = self.metrics.rates(id);
        if !self.online
            || task.deleting
            || task.paused
            || self.scheduler.gates.blocked(task.protocol)
        {
            rates.download_rate = 0;
            rates.upload_rate = 0;
        }
        Ok(TaskView {
            rates,
            needs_prepare: self.engine.needs_prepare(id),
            task,
            recovery_blocked: self.engine.recovery_blocked(id)?,
            layout_revision: self
                .engine
                .current_disk(id)
                .and_then(|d| d.manifest.layout_revision()),
            global_paused: self.scheduler.gates.all,
            protocol_paused: self.scheduler.gates.protocols.contains(&task.protocol),
            priority: self
                .scheduler
                .priority
                .get(&id)
                .copied()
                .unwrap_or_default(),
        })
    }

    fn session_view(&self) -> SessionView {
        let bw = self.engine.bandwidth();
        SessionView {
            online: self.online,
            global_paused: self.scheduler.gates.all,
            sharing_enabled: self.engine.global_sharing(),
            paused_protocols: self.scheduler.gates.protocols.clone(),
            slots: self.scheduler.slots,
            active: self.scheduler.usage(),
            windows: self.scheduler.pool.usage(),
            network: self.network.usage(),
            control_download: bw.control_usage(Direction::Download),
            control_upload: bw.control_usage(Direction::Upload),
        }
    }

    pub(super) fn answer(&mut self, query: Query) {
        self.observe(query, Change::Stable, &mut None);
    }

    fn observe(&mut self, query: Query, change: Change, barrier: &mut Option<watch::Sender<()>>) {
        let wait = || {
            barrier
                .get_or_insert_with(|| watch::Sender::new(()))
                .subscribe()
        };
        let membership = |id| matches!(change, Change::Membership(task) if task == id);
        match query {
            Query::Ids(reply) => {
                respond(reply, matches!(change, Change::Membership(_)), wait, || {
                    Ok(self.engine.list_ids())
                });
            }
            Query::List(reply) => {
                respond(reply, !matches!(change, Change::Stable), wait, || {
                    self.engine
                        .list_ids()
                        .into_iter()
                        .map(|id| Ok((id, self.task_view(id)?)))
                        .collect()
                });
            }
            Query::Session(reply) => {
                respond(
                    reply,
                    matches!(change, Change::State(Target::All | Target::Protocol(_))),
                    wait,
                    || Ok(self.session_view()),
                );
            }
            Query::Connections(id, reply) => {
                respond(reply, membership(id), wait, || {
                    self.engine.snapshot(id)?;
                    Ok(self.network.connections(id))
                });
            }
            Query::Limit(scope, reply) => {
                respond(
                    reply,
                    matches!(scope, Scope::Task(id, _) if membership(id)),
                    wait,
                    || self.limit_view(scope),
                );
            }
            Query::Traffic(id, direction, connection, reply) => {
                respond(reply, membership(id), wait, || {
                    self.traffic_view(id, direction, connection)
                });
            }
            Query::Metrics(id, reply) => {
                respond(reply, !matches!(change, Change::Stable), wait, || {
                    if self.saved_history(id) {
                        return Ok(None);
                    }
                    self.metrics.view(&self.engine, id).map(Some)
                });
            }
            Query::Lookup(id, expected, reply) => {
                let receipt = self.journal.lookup(id, expected.as_deref());
                let _ = reply.send(receipt);
            }
            Query::Read(id, reply) => {
                if reply.is_closed() {
                    return;
                }
                let snapshot = self.task_view(id);
                let pending = membership(id)
                    || matches!(change, Change::State(target)
                    if snapshot.is_ok_and(|s| target.matches(id, s.task.protocol)));
                respond(reply, pending, wait, || snapshot);
            }
            Query::Usage(reply) => {
                let _ = reply.send(Ok(self.scheduler.usage()));
            }
        }
    }

    // 保持数据库调用顺序。事务完成优先，持续查询不能推迟命令提交。
    pub(super) async fn database<T: Send + 'static>(
        &mut self,
        change: Change,
        job: impl FnOnce(&mut Database) -> Result<T, Error> + Send + 'static,
    ) -> Result<T, Error> {
        let store = self.store.clone().ok_or(Error::Unsupported)?;
        let call = store.call(move |db| match change {
            Change::State(Target::Task(id)) | Change::Membership(id) => {
                crate::storage::with_task(id, || job(db))
            }
            _ => job(db),
        });
        tokio::pin!(call);
        // 首个冲突读才建立屏障。成功、失败及控制器异常退出都会释放发送端。
        let mut barrier = None;
        loop {
            tokio::select! {
                biased;
                result = &mut call => return result,
                Some(query) = self.queries.recv() => self.observe(query,change,&mut barrier),
            }
        }
    }
}

#[cfg(test)]
mod tests;
