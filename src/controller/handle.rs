//! 运行时组装入口。每个实例只创建一份任务表、限速器、连接管理、请求窗口与协议登记表。
use super::{Config, Management, Message, worker};
use crate::{
    Bandwidth, Engine, Error,
    network::Network,
    storage::{Store, StorePath},
    transfer::Pool,
};
use std::{path::PathBuf, sync::Arc};
use tokio::{
    sync::{Notify, mpsc},
    task::JoinHandle,
};

/// 同一个控制器的轻量句柄。克隆共享有限队列和带宽分配器。
#[derive(Clone)]
pub struct EngineHandle {
    pub(crate) events: crate::task::TaskEvents,
    pub(crate) updates: tokio::sync::watch::Receiver<()>, // 管理意图变更提示，调度时重新读取
    pub(crate) default_trackers: tokio::sync::watch::Sender<Vec<String>>,
    pub(crate) ed_servers: tokio::sync::watch::Sender<Option<Vec<std::net::SocketAddrV4>>>,
    pub(crate) ed2k: crate::ed2k::Registry,
    pub(crate) crypto: crate::network::direct::CryptoWorkers, // BT 和 ED2K 共享握手计算上限
    pub(crate) bt: crate::bt::Registry,
    pub(super) network: Network,
    pub(super) pool: Pool,
    pub(super) sync: Option<(Arc<tokio::sync::Semaphore>, Arc<std::path::Path>)>,
    pub(super) management: Management,
    pub(super) changed: Arc<Notify>,
    pub(super) bandwidth: Bandwidth,
}

impl EngineHandle {
    pub(crate) fn for_task(&self, id: crate::TaskId) -> Self {
        if !self.pool.task_scoped() {
            return self.clone();
        }
        Self {
            bandwidth: self.bandwidth.for_task(id),
            ..self.clone()
        }
    }

    /// 在当前 Tokio 运行时启动独立控制器。没有运行时返回 NoRuntime。
    /// 释放全部句柄或主动 close 后，等待 JoinHandle 可确认现有作业均已退出。
    pub fn start(config: Config) -> Result<(Self, JoinHandle<()>), Error> {
        let runtime = tokio::runtime::Handle::try_current().map_err(|_| Error::NoRuntime)?;
        let (handle, worker, receiver) = Self::build(config)?;
        Ok((handle, runtime.spawn(worker.run(receiver))))
    }

    /// 在宿主提供的目录下打开 application/db/tasks.sqlite3。仅清空明确匹配旧引擎的冲突库。
    /// 不读取旧引擎偏好，不迁移用户文件。普通配置仅指定资源边界，P2P 任务默认持续分享。
    pub async fn open_trial(
        config: Config,
        app_data: impl Into<PathBuf>,
    ) -> Result<(Self, JoinHandle<()>), Error> {
        Self::open_application(config, app_data.into(), None).await
    }

    pub(crate) async fn open_application(
        config: Config,
        root: PathBuf,
        rebind: Option<crate::storage::RebindInput>,
    ) -> Result<(Self, JoinHandle<()>), Error> {
        Self::open_store(config, StorePath::Application(root, rebind)).await
    }

    /// 打开专属任务库并等待恢复完成。仅接受绝对路径，父目录须已存在。
    /// 非本内核数据库或版本不匹配返回 InvalidStore，同时打开同一库返回 Busy。
    /// 释放任务句柄后调用 shutdown 并等待返回的工作任务退出，可确认末次持久化结果。
    pub async fn open(
        config: Config,
        path: impl Into<PathBuf>,
    ) -> Result<(Self, JoinHandle<()>), Error> {
        Self::open_store(config, StorePath::Explicit(path.into())).await
    }

    async fn open_store(
        config: Config,
        location: StorePath,
    ) -> Result<(Self, JoinHandle<()>), Error> {
        let runtime = tokio::runtime::Handle::try_current().map_err(|_| Error::NoRuntime)?;
        let (mut handle, mut worker, receiver) = Self::build(config)?;
        let (store, recovered, database_path) = Store::open(location).await?;
        worker.recover(store, recovered)?;
        handle.sync = Some((worker.sync_slots.clone(), database_path));
        Ok((handle, runtime.spawn(worker.run(receiver))))
    }

    pub(super) fn build(
        config: Config,
    ) -> Result<(Self, worker::Worker, mpsc::Receiver<Message>), Error> {
        if config.queue_capacity.get() > tokio::sync::Semaphore::MAX_PERMITS {
            return Err(Error::InvalidInput);
        }
        let (sender, receiver) = mpsc::channel(config.queue_capacity.get());
        let (queries, observations) = mpsc::channel(config.queue_capacity.get());
        let engine = Engine::default();
        let bandwidth = engine.bandwidth();
        let pool = Pool::new(config.windows, config.queue_capacity.get())?;
        let changed = Arc::new(Notify::new());
        let (updates, listener) = tokio::sync::watch::channel(());
        let handle = Self {
            events: engine.events.clone(),
            updates: listener,
            default_trackers: tokio::sync::watch::channel(Vec::new()).0,
            ed_servers: tokio::sync::watch::channel(None).0,
            ed2k: engine.ed2k.clone(),
            bt: engine.bt.clone(),
            crypto: Default::default(),
            network: Network::new(changed.clone(), pool.clone(), bandwidth.activity.clone()),
            pool: pool.clone(),
            sync: None,
            management: Management { sender, queries },
            changed: changed.clone(),
            bandwidth,
        };
        let worker = worker::Worker::new(
            engine,
            config,
            changed,
            pool,
            handle.network.clone(),
            observations,
            updates,
        );
        Ok((handle, worker, receiver))
    }
}
