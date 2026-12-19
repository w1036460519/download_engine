//! 运行时组装入口。每个实例只创建一份任务表、限速器、连接管理、请求窗口与协议登记表。
use super::{Config, Management, Message, worker};
use crate::{Bandwidth, Engine, Error, network::Network, storage::Store, transfer::Pool};
use std::{path::PathBuf, sync::Arc};
use tokio::{
    sync::{Notify, mpsc},
    task::JoinHandle,
};

/// 同一个控制器的轻量句柄。克隆共享有限队列和带宽分配器。
#[derive(Clone)]
pub struct EngineHandle {
    pub(crate) updates: tokio::sync::watch::Receiver<()>, // 管理意图变更提示，调度时重新读取
    pub(crate) ed2k: crate::ed2k::Registry,
    pub(crate) crypto: crate::network::direct::CryptoWorkers, // BT 和 ED2K 共享握手计算上限
    pub(crate) bt: crate::bt::Registry,
    pub(super) network: Network,
    pub(super) pool: Pool,
    pub(super) sync: Option<(Arc<tokio::sync::Semaphore>, crate::storage::Identity)>,
    pub(super) management: Management,
    pub(super) changed: Arc<Notify>,
    pub(super) bandwidth: Bandwidth,
}

impl EngineHandle {
    /// 在当前 Tokio 运行时启动独立控制器。没有运行时返回 NoRuntime。
    /// 释放全部句柄或主动 close 后，等待 JoinHandle 可确认现有作业均已退出。
    pub fn start(config: Config) -> Result<(Self, JoinHandle<()>), Error> {
        let runtime = tokio::runtime::Handle::try_current().map_err(|_| Error::NoRuntime)?;
        let (handle, worker, receiver) = Self::build(config)?;
        Ok((handle, runtime.spawn(worker.run(receiver))))
    }

    /// 在已存在的应用私有目录中打开 kernel-trial/tasks.sqlite3。
    /// 不读取旧引擎偏好，不迁移用户文件。普通配置仅指定资源边界，P2P 任务默认持续分享。
    pub async fn open_trial(
        config: Config,
        app_data: impl Into<PathBuf>,
    ) -> Result<(Self, JoinHandle<()>), Error> {
        tokio::runtime::Handle::try_current().map_err(|_| Error::NoRuntime)?;
        let db = crate::storage::trial_database(app_data.into()).await?;
        Self::open(config, db).await
    }

    /// 打开专属任务库并等待恢复完成。仅接受绝对路径，父目录须已存在。
    /// 非本内核数据库或版本不匹配返回 InvalidStore，同时打开同一库返回 Busy。
    /// 释放任务句柄后调用 shutdown 并等待返回的工作任务退出，可确认末次持久化结果。
    pub async fn open(
        config: Config,
        path: impl Into<PathBuf>,
    ) -> Result<(Self, JoinHandle<()>), Error> {
        let runtime = tokio::runtime::Handle::try_current().map_err(|_| Error::NoRuntime)?;
        let (mut handle, mut worker, receiver) = Self::build(config)?;
        let (store, recovered, identity) =
            Store::open(path.into(), config.completed_history.get()).await?;
        worker.recover(store, recovered).await?;
        handle.sync = Some((worker.sync_slots.clone(), identity));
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
        let pool = Pool::new(config.windows, config.queue_capacity.get())?;
        let changed = Arc::new(Notify::new());
        let (updates, listener) = tokio::sync::watch::channel(());
        let handle = Self {
            updates: listener,
            ed2k: crate::ed2k::Registry::default(),
            bt: crate::bt::Registry::default(),
            crypto: Default::default(),
            network: Network::new(changed.clone(), pool.clone()),
            pool: pool.clone(),
            sync: None,
            management: Management { sender, queries },
            changed: changed.clone(),
            bandwidth: engine.bandwidth(),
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
