//! 应用运行时。持有一个控制器与一套资源管理器，负责调度已由应用批准的来源。
//! Manager 可在创建任务时一并保存私有恢复参数，重启后按原任务实例重新绑定驱动。
mod edonkey;
mod inbound;
mod jobs;
pub use edonkey::{
    Ed2kCallback, Ed2kConfig, Ed2kIncoming, Ed2kKad, Ed2kServer, Ed2kState, Ed2kTask,
};
mod bittorrent;
pub use bittorrent::{BtConfig, BtDht, BtSource, BtState, BtTask, TrackerInput};
mod dispatch;
mod http;

pub use crate::http::RetryPolicy;

use crate::{
    ControlBudget, EngineHandle, Error, Management, TaskId, controller,
    http::{Client, HttpError},
    network::{Limits, NetworkError, Policy},
    transfer::DiskId,
};
use std::{num::NonZeroUsize, path::PathBuf, sync::Arc};
use tokio::{
    sync::{mpsc, oneshot, watch},
    task::JoinHandle,
    time::Instant,
};

/// 资源策略由宿主明确提供。HTTP 多任务共享客户端和现有 HTTP/2 连接池。
pub struct Config {
    pub controller: controller::Config,
    pub network: Limits,
    pub policy: Policy,
    pub control_download: ControlBudget,
    pub control_upload: ControlBudget,
    pub http: Client,
    /// 同时推进的 HTTP 任务上限，包含连接与探测中的任务。正文仍须竞争共享下载名额。
    pub http_jobs: NonZeroUsize,
    pub retry: RetryPolicy,
}

/// HTTP 驱动的调度事实。下载进度、用户意图和暂停范围仍由 Management 提供。
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum HttpState {
    /// 任务已恢复，应用尚未为本次运行提供原地址。
    AwaitingSource,
    Queued,
    Paused,
    Offline,
    Blocked,
    Running,
    Waiting {
        until: Instant,
        reason: HttpError,
    },
    Failed(HttpError),
    Completed,
    Removed,
    Closed,
}

/// 单个协议驱动的当前状态。与控制器快照分开，避免将下载完成和分享驱动失败相互覆盖。
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum DriverState {
    Http(HttpState),
    Bt(BtState),
    Ed2k(Ed2kState),
}

/// 轻量列表与单项查询共用的任务视图，不持有来源、连接或文件句柄。
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct TaskStatus {
    pub id: TaskId,
    pub view: controller::TaskView,
    pub driver: DriverState,
}

/// 只观察调度变化。释放观察者不影响传输，也不持有 URL 或文件。
#[derive(Clone)]
pub struct HttpTask {
    id: TaskId,
    state: watch::Receiver<HttpState>,
}

impl HttpTask {
    pub fn id(&self) -> TaskId {
        self.id
    }

    pub fn state(&self) -> HttpState {
        *self.state.borrow()
    }

    /// 当前状态满足条件时立即返回。观察者可以跳过短暂的中间状态。
    pub async fn wait_for(
        &mut self,
        condition: impl FnMut(&HttpState) -> bool,
    ) -> Result<HttpState, Error> {
        self.state
            .wait_for(condition)
            .await
            .map(|v| *v)
            .map_err(|_| Error::Closed)
    }
}

enum Binding {
    Add {
        output: PathBuf,
        paused: bool,
        input: Option<controller::TaskInput>,
    },
    Restore(TaskId),
}

struct Source {
    url: Arc<str>,
    disk: DiskId,
}

type Response = oneshot::Sender<Result<HttpTask, HttpError>>;
enum Request {
    BtInbound(Arc<BtConfig>, oneshot::Sender<Vec<TaskId>>),
    EdInbound(
        Arc<Ed2kConfig>,
        oneshot::Sender<Vec<std::sync::Weak<crate::ed2k::Task>>>,
    ),
    Bt(bittorrent::Request),
    Ed2k(edonkey::Request),
    State(TaskId, controller::TaskView, oneshot::Sender<TaskStatus>),
    List(
        Vec<(TaskId, controller::TaskView)>,
        oneshot::Sender<Vec<TaskStatus>>,
    ),
    Bind(Binding, Source, Response),
    Retry(TaskId, Response),
}

/// 此入口独占试用库。应用通过 management 控制任务，通过 shutdown 等待最后一次持久化。
pub struct Runtime {
    handle: EngineHandle,
    requests: mpsc::Sender<Request>,
    owner: JoinHandle<Result<(), Error>>,
    listeners: tokio::task::JoinSet<()>,
    tcp: Vec<inbound::TcpControl>,
    network_change: tokio::sync::Mutex<()>,
    stop_listeners: tokio_util::sync::CancellationToken,
}

impl Runtime {
    /// watch 保存最新快照。没有活动任务时也保留，暂停和排队期间无需遍历任务。
    pub fn configure_discovery(
        &self,
        trackers: Vec<String>,
        servers: Vec<std::net::SocketAddrV4>,
    ) -> Result<(), Error> {
        if trackers.len() > 4096
            || servers.len() > 64
            || servers
                .iter()
                .any(|a| !crate::network::address_ok((*a).into()))
        {
            return Err(Error::InvalidInput);
        }
        self.handle.default_trackers.send_if_modified(|old| {
            if *old == trackers {
                return false;
            }
            *old = trackers;
            true
        });
        self.handle.ed_servers.send_if_modified(|old| {
            if old.as_ref() == Some(&servers) {
                return false;
            }
            *old = Some(servers);
            true
        });
        Ok(())
    }

    pub async fn open_trial(config: Config, app_data: impl Into<PathBuf>) -> Result<Self, Error> {
        Self::open(config, app_data, false, None).await
    }

    /// 宿主应用按任务分配连接、拨号和双向传输窗口。共享服务仍保留自身的保护。
    pub async fn open_task_scoped(
        config: Config,
        app_data: impl Into<PathBuf>,
    ) -> Result<Self, Error> {
        Self::open_task_scoped_with_rebind(config, app_data, None).await
    }

    /// 仅移动沙盒的宿主需要提供输入记录转换器。转换随任务库事务一起提交。
    pub async fn open_task_scoped_with_rebind(
        config: Config,
        app_data: impl Into<PathBuf>,
        rebind: Option<crate::storage::RebindInput>,
    ) -> Result<Self, Error> {
        Self::open(config, app_data, true, rebind).await
    }

    async fn open(
        mut config: Config,
        app_data: impl Into<PathBuf>,
        task_scoped: bool,
        rebind: Option<crate::storage::RebindInput>,
    ) -> Result<Self, Error> {
        config.retry.validate()?;
        if task_scoped {
            config.network.connections = usize::MAX;
            config.network.per_ip = usize::MAX;
            config.network.per_origin = usize::MAX;
            config.network.dialing = usize::MAX;
        }
        let (handle, worker) =
            EngineHandle::open_application(config.controller, app_data.into(), rebind).await?;
        if task_scoped {
            let slots = handle.management().session().await?.slots.downloads;
            handle.network().scope_by_task(slots);
        }
        if let Err(error) = config.configure(&handle) {
            let _ = handle.shutdown().await;
            let _ = worker.await;
            return Err(error);
        }
        let (requests, incoming) = mpsc::channel(config.controller.queue_capacity.get());
        let owner = tokio::spawn(dispatch::run(handle.clone(), config, incoming, worker));
        Ok(Self {
            handle,
            requests,
            owner,
            listeners: Default::default(),
            stop_listeners: Default::default(),
            tcp: Vec::new(),
            network_change: Default::default(),
        })
    }

    pub fn management(&self) -> Management {
        self.handle.management()
    }

    /// 订阅本实例后续的任务变化。先订阅，再取初始快照。通知可合并，唤醒后读取最新状态即可。
    /// 读取任务、连接或流量快照不会发布通知，也不唤醒协议驱动。
    pub fn task_events(&self) -> watch::Receiver<()> {
        self.handle.events.subscribe()
    }

    /// 宿主维护一个实例级事件流。监听后先调用 take_io_changes 建立初始统计。
    /// 通知涵盖任务连接和正文结算，不触发任务调度。
    pub fn io_events(&self) -> watch::Receiver<()> {
        self.handle.bandwidth().activity.subscribe()
    }

    /// 原生管理层串行消费一次后按各客户端游标转发。None 表示未读任务过多，须重建快照。
    pub fn take_io_changes(&self) -> Option<std::collections::HashSet<TaskId>> {
        self.handle.bandwidth().activity.take()
    }

    /// 已完成或没有活动流的任务返回零，不构建连接明细。
    pub fn task_connection_count(&self, id: TaskId) -> usize {
        self.handle.network().connection_count(id)
    }

    /// 只读本次运行中指定任务按方向结算的正文流量。复用限速器统计，不包含控制报文。
    /// 未发生传输或任务已移除时返回零，调用方仍需用快照确认实例有效。
    pub fn task_transferred(&self, id: TaskId, direction: crate::Direction) -> u128 {
        self.handle
            .bandwidth()
            .usage(crate::Scope::Task(id, direction))
            .transferred
    }

    pub async fn set_online(&self, online: bool) -> Result<(), Error> {
        // 串行化离线和重连，确保返回成功时监听端口已完成相应切换。
        let _guard = self.network_change.lock().await;
        self.handle.set_online(online).await?;
        for listener in &self.tcp {
            listener.set_online(online).await?;
        }
        if !online {
            let net = self.handle.network();
            tokio::time::timeout(std::time::Duration::from_secs(5), async {
                while net.usage().occupied != 0 {
                    tokio::time::sleep(std::time::Duration::from_millis(10)).await;
                }
            })
            .await
            .map_err(|_| Error::Draining)?;
        }
        Ok(())
    }

    /// 网卡或 VPN 切换后撤销旧网络的来源、连接和端口。离线状态另由 set_online 控制。
    pub fn network_changed(&self) -> Result<u64, NetworkError> {
        self.handle.network().network_changed()
    }

    /// 按批量快照提取 P2P 终止失败，已完成但分享失败的任务也包含在内。
    pub async fn failed_p2p_tasks(&self) -> Result<std::collections::HashSet<TaskId>, Error> {
        Ok(self
            .task_list()
            .await?
            .into_iter()
            .filter_map(|task| {
                matches!(
                    task.driver,
                    DriverState::Bt(BtState::Failed(_)) | DriverState::Ed2k(Ed2kState::Failed(_))
                )
                .then_some(task.id)
            })
            .collect())
    }

    pub async fn http_output(&self, task: TaskId) -> Result<PathBuf, Error> {
        self.handle.http_output(task).await
    }

    /// 文件中各片的实时位置和可安全恢复的位置。
    pub async fn http_pieces(&self, task: TaskId) -> Result<Vec<crate::http::HttpPiece>, Error> {
        self.handle.http_pieces(task).await
    }

    /// 一次读取控制器全部任务，再按不可复用的实例号批量补齐驱动状态。
    /// 保持控制器的创建顺序。等待持久化事务时不占用驱动调度循环。
    pub async fn task_list(&self) -> Result<Vec<TaskStatus>, Error> {
        let rows = self.management().list().await?;
        if rows.is_empty() {
            return Ok(Vec::new());
        }
        let (tx, rx) = oneshot::channel();
        self.requests
            .send(Request::List(rows, tx))
            .await
            .map_err(|_| Error::Closed)?;
        rx.await.map_err(|_| Error::Closed)
    }

    /// 查询单个实例的快照和驱动状态，不创建来源或扫描连接。
    pub async fn task_status(&self, task: TaskId) -> Result<TaskStatus, Error> {
        let view = self.management().snapshot(task).await?;
        self.with_driver(task, view).await
    }

    /// 页面查询优先使用任务记录和恢复进度。暂停、完成时无需协议驱动响应。
    pub async fn display_status(&self, id: TaskId) -> Result<TaskStatus, Error> {
        let mut view = self.management().snapshot(id).await?;
        if view.task.paused
            || view.global_paused
            || view.protocol_paused
            || view.task.download == crate::Download::Completed
        {
            view.rates = Default::default();
            let driver = match view.task.protocol {
                crate::Protocol::Http => DriverState::Http(HttpState::AwaitingSource),
                crate::Protocol::Bt => DriverState::Bt(BtState::AwaitingSource),
                crate::Protocol::Ed2k => DriverState::Ed2k(Ed2kState::AwaitingSource),
            };
            return Ok(TaskStatus { id, view, driver });
        }
        self.with_driver(id, view).await
    }

    async fn with_driver(
        &self,
        id: TaskId,
        view: controller::TaskView,
    ) -> Result<TaskStatus, Error> {
        let (tx, rx) = oneshot::channel();
        self.requests
            .send(Request::State(id, view, tx))
            .await
            .map_err(|_| Error::Closed)?;
        rx.await.map_err(|_| Error::Closed)
    }

    /// 未绑定的已完成任务仍返回 Completed。查询不会重新添加或启动任务。
    pub async fn http_state(&self, task: TaskId) -> Result<HttpState, Error> {
        match self.task_status(task).await?.driver {
            DriverState::Http(state) => Ok(state),
            _ => Err(Error::Unsupported),
        }
    }

    async fn request(
        &self,
        build: impl FnOnce(Response) -> Request,
    ) -> Result<HttpTask, HttpError> {
        let (tx, rx) = oneshot::channel();
        let slot = self.requests.reserve().await.map_err(|_| Error::Closed)?;
        slot.send(build(tx));
        rx.await.map_err(|_| Error::Closed)?
    }

    async fn bind(&self, binding: Binding, url: &str, disk: DiskId) -> Result<HttpTask, HttpError> {
        if url.len() > crate::http::MAX_URL_BYTES {
            return Err(HttpError::Address);
        }
        self.request(|tx| {
            Request::Bind(
                binding,
                Source {
                    url: url.into(),
                    disk,
                },
                tx,
            )
        })
        .await
    }

    /// 受理后自动调度。重复添加沿用任务、暂停意图和重试预算。
    pub async fn add_http(
        &self,
        url: &str,
        output: PathBuf,
        disk: DiskId,
        paused: bool,
    ) -> Result<HttpTask, HttpError> {
        self.bind(
            Binding::Add {
                output,
                paused,
                input: None,
            },
            url,
            disk,
        )
        .await
    }

    /// 随 HTTP 任务提交 Manager 的恢复来源。来源不参与判重，重复添加保留首份记录。
    pub async fn add_http_with_input(
        &self,
        url: &str,
        output: PathBuf,
        disk: DiskId,
        paused: bool,
        input: controller::TaskInput,
    ) -> Result<HttpTask, HttpError> {
        self.bind(
            Binding::Add {
                output,
                paused,
                input: Some(input),
            },
            url,
            disk,
        )
        .await
    }

    /// 按原实例与原始地址摘要重新绑定。不会补建已删除的任务或解除暂停。
    pub async fn restore_http(
        &self,
        task: TaskId,
        url: &str,
        disk: DiskId,
    ) -> Result<HttpTask, HttpError> {
        self.bind(Binding::Restore(task), url, disk).await
    }

    /// 只重置已失败的驱动。不能跳过仍在生效的重试等待。
    pub async fn retry_http(&self, task: TaskId) -> Result<HttpTask, HttpError> {
        self.request(|tx| Request::Retry(task, tx)).await
    }

    /// 并行收尾三协议驱动，等待控制器提交可靠状态并释放共享服务端口。
    /// Tracker 停止通告有独立超时，成功退出不保证远端收到通告。
    pub async fn shutdown(mut self) -> Result<(), Error> {
        self.stop_listeners.cancel();
        while self.listeners.join_next().await.is_some() {}
        drop(self.requests);
        self.owner.await.map_err(|_| Error::Closed)?
    }
}

impl Config {
    fn configure(&self, h: &EngineHandle) -> Result<(), Error> {
        h.network()
            .configure(self.network, self.policy)
            .map_err(|e| match e {
                NetworkError::Control(error) => error,
                _ => Error::InvalidInput,
            })?;
        h.bandwidth()
            .set_control(crate::Direction::Download, self.control_download)?;
        h.bandwidth()
            .set_control(crate::Direction::Upload, self.control_upload)?;
        Ok(())
    }
}
