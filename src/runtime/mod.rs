//! 应用运行时。持有一个控制器与一套资源管理器，负责调度已由应用批准的来源。
//! HTTP 地址、BT 与 ED2K 来源和访问授权只在内存保留。重启后由应用按原任务实例重新提供。
mod edonkey;
mod inbound;
mod jobs;
pub use edonkey::{
    Ed2kCallback, Ed2kConfig, Ed2kIncoming, Ed2kKad, Ed2kServer, Ed2kState, Ed2kTask,
};
mod bittorrent;
pub use bittorrent::{BtConfig, BtDht, BtSource, BtState, BtTask, BtUtp};
mod dispatch;
mod retry;

pub use retry::RetryPolicy;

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
    Add { output: PathBuf, paused: bool },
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
    FailedP2p(oneshot::Sender<std::collections::HashSet<TaskId>>),
    State(TaskId, oneshot::Sender<Result<HttpState, Error>>),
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
    utp_listener: Option<Arc<BtUtp>>,
    stop_listeners: tokio_util::sync::CancellationToken,
}

impl Runtime {
    pub async fn open_trial(config: Config, app_data: impl Into<PathBuf>) -> Result<Self, Error> {
        config.retry.validate()?;
        let (handle, worker) = EngineHandle::open_trial(config.controller, app_data).await?;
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
            utp_listener: None,
        })
    }

    pub fn management(&self) -> Management {
        self.handle.management()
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
        if online && let Some(port) = &self.utp_listener {
            // 重新上线应先完成本地绑定尝试。单个 UDP 端口失败不影响其他传输。
            let _ = port.endpoint(&self.handle).await;
        }
        Ok(())
    }

    /// 网卡或 VPN 切换后撤销旧网络的来源、连接和端口。离线状态另由 set_online 控制。
    pub fn network_changed(&self) -> Result<u64, NetworkError> {
        self.handle.network().network_changed()
    }

    /// 批量读取 BT 和 ED2K 已退出的失败驱动。下载完成和分享驱动失败可以同时成立。
    /// 管理列表按不可复用的实例号取交集，无需逐个查询已完成任务的连接详情。
    pub async fn failed_p2p_tasks(&self) -> Result<std::collections::HashSet<TaskId>, Error> {
        let (tx, rx) = oneshot::channel();
        self.requests
            .send(Request::FailedP2p(tx))
            .await
            .map_err(|_| Error::Closed)?;
        rx.await.map_err(|_| Error::Closed)
    }

    pub async fn http_output(&self, task: TaskId) -> Result<PathBuf, Error> {
        self.handle.http_output(task).await
    }

    /// 未绑定的已完成任务仍返回 Completed。查询不会重新添加或启动任务。
    pub async fn http_state(&self, task: TaskId) -> Result<HttpState, Error> {
        let (tx, rx) = oneshot::channel();
        self.requests
            .send(Request::State(task, tx))
            .await
            .map_err(|_| Error::Closed)?;
        rx.await.map_err(|_| Error::Closed)?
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
        self.bind(Binding::Add { output, paused }, url, disk).await
    }

    /// 按原实例与规范化地址摘要重新绑定。不会补建已删除的任务或解除暂停。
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
        let result = self.owner.await.map_err(|_| Error::Closed)?;
        crate::bt::bt_log!("traffic.final {:?}", self.handle.bandwidth().bt_traffic());
        result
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
