//! ED2K 显式绑定任务、文件和发现权限。观察者不持有服务或文件租约。
mod driver;
mod peers;
mod services;
pub use services::{Ed2kKad, Ed2kServer};

use super::{Runtime, jobs};
use crate::{
    EngineHandle, Error, TaskId,
    ed2k::{self, Ed2kError, Link, PeerState, QueuePosition, Task, kad, server},
    network::{Limits, NetworkError, Path, Source},
};
use futures_util::future::BoxFuture;
use std::{
    io,
    net::{SocketAddr, SocketAddrV4},
    path::PathBuf,
    sync::{Arc, Weak},
    time::Duration,
};
use tokio::{
    net::TcpStream,
    sync::{oneshot, watch},
    time::Instant,
};
use tokio_util::sync::CancellationToken;

type Result<T> = std::result::Result<T, Ed2kError>;

/// 宿主按目标从自己的监听器交付一个尚未读取 Hello 的回连。仅在信令发送后调用。
pub type Ed2kIncoming =
    Arc<dyn Fn(Ed2kCallback) -> BoxFuture<'static, io::Result<TcpStream>> + Send + Sync>;
pub enum Ed2kCallback {
    Server(server::Peer),
    Kad(kad::Callback),
}

/// 同一实例重复提交须复用配置。链接内的地址提示不产生拨号授权。
pub struct Ed2kConfig {
    pub connection: ed2k::Config,
    pub allow: ed2k::PeerPolicy,
    pub direct: Vec<SocketAddrV4>,
    pub server: Option<Arc<Ed2kServer>>,
    pub kad: Option<Arc<Ed2kKad>>,
    pub exchange: bool,
    pub udp_reask: bool,
    pub incoming: Option<Ed2kIncoming>,
    pub session_timeout: Duration,
}
impl Ed2kConfig {
    fn validate(&self) -> Result<()> {
        let c = self.connection;
        if c.user_hash == [0; 16]
            || c.expected_user
                .is_some_and(|u| u == [0; 16] || u == c.user_hash)
            || [c.idle_timeout, self.session_timeout]
                .iter()
                .any(|&d| d.is_zero() || Instant::now().checked_add(d).is_none())
            || self.direct.len() > ed2k::MAX_SOURCES
            || self.direct.iter().any(|&a| !ed2k::valid_peer(a))
        {
            return Err(Error::InvalidInput.into());
        }
        if let Some(s) = &self.server {
            if !s.settings.servers.is_empty() {
                s.settings.validate(&s.policy)?;
            }
            if (s.settings.user_hash, s.settings.port, s.policy.peer_crypt)
                != (c.user_hash, c.port, c.crypt)
            {
                return Err(Error::Conflict.into());
            }
        }
        if let Some(k) = &self.kad {
            k.settings.validate(k.local)?;
            if k.settings.tcp_port != c.port {
                return Err(Error::Conflict.into());
            }
        }
        Ok(())
    }
}

#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub enum Ed2kState {
    AwaitingSource,
    Queued,
    Paused,
    Offline,
    Blocked,
    Downloading,
    Sharing,
    Completed,
    Failed(Ed2kError),
    Removed,
    Closed,
}

pub(super) struct Status {
    state: Ed2kState,
    last_error: Option<Ed2kError>,
    server: Weak<server::Tracking>,
    kad: Weak<kad::Tracking>,
}

impl jobs::Status for Status {
    type State = Ed2kState;
    type Config = Ed2kConfig;
    type Observer = Ed2kTask;
    fn finish(&mut self, state: Ed2kState) -> bool {
        self.state = state;
        matches!(state, Ed2kState::Failed(_))
    }
}

#[derive(Clone)]
pub struct Ed2kTask {
    id: TaskId,
    task: Weak<Task>,
    config: Weak<Ed2kConfig>,
    stop: CancellationToken,
    status: watch::Receiver<Status>,
}
impl Ed2kTask {
    pub(super) fn weak(&self) -> Weak<Task> {
        self.task.clone()
    }
    pub fn id(&self) -> TaskId {
        self.id
    }
    pub fn state(&self) -> Ed2kState {
        self.status.borrow().state
    }
    pub fn last_error(&self) -> Option<Ed2kError> {
        self.status.borrow().last_error
    }
    /// 实时登录状态，含本机 High/Low ID 以及登录失败后的重试时刻。
    pub fn server_state(&self) -> Option<server::State> {
        self.status
            .borrow()
            .server
            .upgrade()
            .map(|t| t.server_state())
    }
    pub async fn wait_for(
        &mut self,
        mut condition: impl FnMut(&Ed2kState) -> bool,
    ) -> std::result::Result<Ed2kState, Error> {
        self.status
            .wait_for(|s| condition(&s.state))
            .await
            .map(|s| s.state)
            .map_err(|_| Error::Closed)
    }
    pub fn queue_positions(&self) -> Vec<QueuePosition> {
        self.task
            .upgrade()
            .map_or_else(Vec::new, |t| t.queue_positions())
    }
    pub fn peers(&self) -> Vec<(Source, PeerState)> {
        self.task.upgrade().map_or_else(Vec::new, |t| t.peers())
    }
    /// 由宿主为单个文件等待并服务一次上传邀请。Server 邀请没有文件标识，不能自动猜测任务。
    /// 只接受 ServerCallback 和 UdpCallback。占用同一服务的第二个等待者返回 Busy。
    pub async fn serve_callback(&self, path: Path) -> Result<()> {
        let cfg = self.config.upgrade().ok_or(Error::Closed)?;
        let deadline = Instant::now() + cfg.session_timeout;
        let serve = async {
            match path {
                Path::ServerCallback => {
                    let tracking = self
                        .status
                        .borrow()
                        .server
                        .upgrade()
                        .ok_or(Ed2kError::Capability)?;
                    tracking
                        .wait_callback(deadline)
                        .await?
                        .serve(cfg.connection, deadline)
                        .await
                }
                Path::UdpCallback => {
                    let tracking = self
                        .status
                        .borrow()
                        .kad
                        .upgrade()
                        .ok_or(Ed2kError::Capability)?;
                    let mut listener = tracking.listen_callbacks(deadline)?;
                    listener
                        .next(deadline)
                        .await?
                        .serve(cfg.connection, deadline)
                        .await
                }
                _ => Err(Ed2kError::Capability),
            }
        };
        tokio::select! {
            biased;
            _ = self.stop.cancelled() => Err(Ed2kError::Cancelled),
            r = serve => r,
        }
    }

    /// 宿主明确选定此任务后交付普通入站上传。仅服务仍获准分享的已验证片。
    pub async fn accept(&self, stream: TcpStream) -> Result<()> {
        let task = self.task.upgrade().ok_or(Error::Closed)?;
        let cfg = self.config.upgrade().ok_or(Error::Closed)?;
        if !matches!(stream.peer_addr()?, SocketAddr::V4(a) if (cfg.allow)(a)) {
            return Err(NetworkError::Policy.into());
        }
        tokio::select! {
            biased;
            _ = self.stop.cancelled() => Err(Ed2kError::Cancelled),
            r = task.accept(stream, cfg.connection, Instant::now() + cfg.session_timeout) => r,
        }
    }
}

pub(super) enum Request {
    Listen(
        Weak<Ed2kConfig>,
        ed2k::inbound::Inbox,
        oneshot::Sender<std::result::Result<(), Error>>,
    ),
    Attach {
        link: Box<Link>,
        output: PathBuf,
        config: Arc<Ed2kConfig>,
        existing: Option<TaskId>,
        paused: bool,
        input: Option<crate::controller::TaskInput>,
        reply: oneshot::Sender<Result<Ed2kTask>>,
    },
}
impl Runtime {
    pub async fn add_ed2k(
        &self,
        link: Link,
        output: PathBuf,
        config: Arc<Ed2kConfig>,
        paused: bool,
    ) -> Result<Ed2kTask> {
        self.bind_ed2k(link, output, config, None, paused, None)
            .await
    }

    /// 在建档事务中提交原始 ED2K 来源及初始分享策略，再激活驱动。
    pub async fn add_ed2k_with_input(
        &self,
        link: Link,
        output: PathBuf,
        config: Arc<Ed2kConfig>,
        paused: bool,
        input: crate::controller::TaskInput,
    ) -> Result<Ed2kTask> {
        self.bind_ed2k(link, output, config, None, paused, Some(input))
            .await
    }
    /// 只接回原实例。地址、文件或布局不符时不创建、不续传。
    pub async fn restore_ed2k(
        &self,
        id: TaskId,
        link: Link,
        output: PathBuf,
        config: Arc<Ed2kConfig>,
    ) -> Result<Ed2kTask> {
        self.bind_ed2k(link, output, config, Some(id), false, None)
            .await
    }
    async fn bind_ed2k(
        &self,
        link: Link,
        output: PathBuf,
        config: Arc<Ed2kConfig>,
        existing: Option<TaskId>,
        paused: bool,
        input: Option<crate::controller::TaskInput>,
    ) -> Result<Ed2kTask> {
        config.validate()?;
        let (reply, rx) = oneshot::channel();
        self.requests
            .send(super::Request::Ed2k(Request::Attach {
                link: Box::new(link),
                output,
                config,
                existing,
                paused,
                input,
                reply,
            }))
            .await
            .map_err(|_| Error::Closed)?;
        rx.await.map_err(|_| Error::Closed)?
    }
    pub async fn ed2k_state(&self, id: TaskId) -> std::result::Result<Ed2kState, Error> {
        match self.task_status(id).await?.driver {
            super::DriverState::Ed2k(state) => Ok(state),
            _ => Err(Error::Unsupported),
        }
    }
}

#[derive(Default)]
pub(super) struct Registry {
    pub jobs: jobs::Jobs<Status>,
    pool: services::Pool,
    listener: Option<(Weak<Ed2kConfig>, ed2k::inbound::Inbox)>,
}
impl Registry {
    pub async fn request(&mut self, request: Request, h: &EngineHandle, limits: Limits) {
        match request {
            Request::Listen(config, inbox, reply) => {
                let _ = reply.send(if self.listener.is_some() || self.jobs.active() {
                    Err(Error::Conflict)
                } else {
                    self.listener = Some((config, inbox));
                    Ok(())
                });
            }
            Request::Attach {
                link,
                output,
                config,
                existing,
                paused,
                input,
                reply,
            } => {
                let result = async {
                    let services = self.pool.reserve(&config)?;
                    let task = Arc::new(link.attach(h, output, paused, existing, input).await?);
                    let id = task.id();
                    if h.snapshot(id).await?.task.deleting {
                        return Err(Error::Deleting.into());
                    }
                    if let Some(old) = self.jobs.existing(id, &config)? {
                        return Ok(old);
                    }
                    let (publish, status) = watch::channel(Status {
                        state: Ed2kState::Queued,
                        last_error: None,
                        server: Weak::new(),
                        kad: Weak::new(),
                    });
                    let stop = self.jobs.stop.child_token();
                    let observer = Ed2kTask {
                        id,
                        task: Arc::downgrade(&task),
                        config: Arc::downgrade(&config),
                        stop: stop.clone(),
                        status,
                    };
                    let delivery = if let Some(external) = config.incoming.clone() {
                        Some(peers::Delivery::External(external))
                    } else {
                        self.listener.as_ref().and_then(|(owner, queue)| {
                            (owner.as_ptr() == Arc::as_ptr(&config))
                                .then(|| peers::Delivery::Shared(queue.clone()))
                        })
                    };
                    let driver = driver::Driver {
                        delivery,
                        h: h.for_task(id),
                        task,
                        config: config.clone(),
                        limits,
                        services,
                        status: publish.clone(),
                        stop,
                    };
                    let task = self.jobs.start(id, config, observer, publish, driver.run());
                    h.events.publish();
                    Ok(task)
                }
                .await;
                let _ = reply.send(result);
            }
        }
    }
}
