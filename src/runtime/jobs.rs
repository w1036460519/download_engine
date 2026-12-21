//! P2P 实例的所有权交接。任务完成后仍可分享，驱动只在删除、失败或关闭时退出。
use crate::{
    Direction, Download, EngineHandle, Error, Protocol, Snapshot, TaskId, bandwidth::Flow,
    controller::Slots, network::Limits,
};
use std::{collections::HashMap, sync::Arc};
use tokio::{sync::watch, task::JoinSet};
use tokio_util::sync::CancellationToken;

/// 这里只判断是否允许启动，额度由真实拨号、握手和正文请求逐次竞争。
pub(super) fn peer_blocked(
    h: &EngineHandle,
    id: TaskId,
    task: &Snapshot,
    slots: Slots,
    limits: Limits,
) -> bool {
    let (dir, slots) = if task.download == Download::Completed {
        (Direction::Upload, slots.uploads)
    } else {
        (Direction::Download, slots.downloads)
    };
    // ED2K 完成后仍可通过宿主交付的入站连接分享，无需主动拨号。
    let needs_dial = task.protocol == Protocol::Bt || dir == Direction::Download;
    slots == 0
        || limits.connections == 0
        || limits.per_task == 0
        || limits.sources == 0
        || limits.routes == 0
        || (needs_dial && (limits.dialing == 0 || limits.dials_per_second == 0))
        || h.bandwidth().blocked(Flow(id, task.protocol, dir), None)
        || h.network().peer_candidates(task.protocol).is_err()
}

pub(super) trait Status: Send + Sync + Sized + 'static {
    type State: Copy + Send + 'static;
    type Config;
    type Observer: Clone;
    /// 发布终态，返回是否保留失败信息供未绑定时查询。
    fn finish(&mut self, state: Self::State) -> bool;
}

pub(super) struct Jobs<S: Status> {
    tasks: HashMap<TaskId, (Arc<S::Config>, S::Observer)>,
    failed: HashMap<TaskId, S::State>,
    active: JoinSet<(TaskId, watch::Sender<S>, S::State)>,
    pub stop: CancellationToken,
}
impl<S: Status> Default for Jobs<S> {
    fn default() -> Self {
        Self {
            tasks: HashMap::new(),
            failed: HashMap::new(),
            active: JoinSet::new(),
            stop: CancellationToken::new(),
        }
    }
}

impl<S: Status> Jobs<S> {
    pub fn failed_ids(&self) -> impl Iterator<Item = TaskId> + '_ {
        self.failed.keys().copied()
    }

    pub fn active(&self) -> bool {
        !self.tasks.is_empty()
    }

    pub fn matching<'a>(
        &'a self,
        config: &'a Arc<S::Config>,
    ) -> impl Iterator<Item = &'a S::Observer> {
        self.tasks
            .values()
            .filter_map(move |(active, t)| Arc::ptr_eq(active, config).then_some(t))
    }

    pub async fn prune(&mut self, h: &EngineHandle) -> Result<(), Error> {
        if !self.failed.is_empty() {
            let ids: std::collections::HashSet<_> = h.task_ids().await?.into_iter().collect();
            self.failed.retain(|id, _| ids.contains(id));
        }
        Ok(())
    }

    pub fn state(
        &self,
        id: TaskId,
        default: S::State,
        read: fn(&S::Observer) -> S::State,
    ) -> S::State {
        self.failed
            .get(&id)
            .copied()
            .unwrap_or_else(|| self.tasks.get(&id).map_or(default, |(_, t)| read(t)))
    }

    pub fn existing(
        &self,
        id: TaskId,
        config: &Arc<S::Config>,
    ) -> Result<Option<S::Observer>, Error> {
        match self.tasks.get(&id) {
            Some((old, observer)) if Arc::ptr_eq(old, config) => Ok(Some(observer.clone())),
            Some(_) => Err(Error::Conflict),
            None => Ok(None),
        }
    }

    pub fn start(
        &mut self,
        id: TaskId,
        config: Arc<S::Config>,
        observer: S::Observer,
        publish: watch::Sender<S>,
        run: impl Future<Output = S::State> + Send + 'static,
    ) -> S::Observer {
        self.failed.remove(&id);
        self.active.spawn(async move { (id, publish, run.await) });
        self.tasks.insert(id, (config, observer.clone()));
        observer
    }

    pub async fn reap(&mut self) -> Result<(), Error> {
        let Some(done) = self.active.join_next().await else {
            return std::future::pending().await;
        };
        let (id, status, state) = done.map_err(|_| Error::Closed)?;
        // 先释放旧注册，再发布终态。收到失败的调用方可以立即重新授权。
        self.tasks.remove(&id);
        status.send_modify(|s| {
            if s.finish(state) {
                self.failed.insert(id, state);
            }
        });
        Ok(())
    }

    pub async fn shutdown(&mut self) -> Result<(), Error> {
        self.stop.cancel();
        while !self.active.is_empty() {
            self.reap().await?;
        }
        Ok(())
    }
}

pub(super) struct Changes {
    network: watch::Receiver<()>,
    management: watch::Receiver<()>,
    bandwidth: watch::Receiver<()>,
}
impl Changes {
    pub fn new(h: &EngineHandle) -> Self {
        Self {
            network: h.network().changes(),
            management: h.updates.clone(),
            bandwidth: h.bandwidth().availability(),
        }
    }
    pub async fn changed(&mut self) -> Result<(), Error> {
        tokio::select! {
            r = self.network.changed() => r,
            r = self.management.changed() => r,
            r = self.bandwidth.changed() => r,
        }
        .map_err(|_| Error::Closed)
    }
}
