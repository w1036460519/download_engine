//! 运行时持有 Server 登录，任务只登记自己要查找的文件，换网时不得把旧候选带进新会话。
use super::{Ed2kConfig, Result, Task};
use crate::{
    EngineHandle, Error,
    ed2k::{Ed2kError, kad, server},
};
use std::{
    net::SocketAddrV4,
    sync::{Arc, Weak},
};
use tokio::sync::{Mutex, Semaphore, watch};

pub struct Ed2kServer {
    pub settings: server::Settings,
    pub policy: server::Policy,
}
pub struct Ed2kKad {
    pub local: SocketAddrV4,
    pub settings: kad::Settings,
}

/// 同一运行时只登录一次。任务通过弱引用调用查源，不能关闭或接管连接。
struct Server {
    config: Arc<Ed2kServer>,
    live: Mutex<Option<(u64, server::Client)>>,
}
impl Server {
    async fn discover(
        &self,
        h: &EngineHandle,
        task: &Task,
        allow: crate::ed2k::PeerPolicy,
    ) -> Result<ServerFile> {
        // 只串行化启动与登记，网络查询和重试由 Server 驱动异步完成。
        let mut live = self.live.lock().await;
        let epoch = h.network().epoch();
        if let Some((old, client)) = live.as_ref()
            && (*old != epoch || client.snapshot() == server::State::Closed)
        {
            client.shutdown().await;
            *live = None;
        }
        if live.is_none() {
            let client = server::Client::start_managed(
                h,
                self.config.settings.clone(),
                self.config.policy.clone(),
            )
            .await?;
            *live = Some((epoch, client));
        }
        let (_, client) = live.as_ref().unwrap();
        let tracking = Arc::new(client.track(task, allow).await?);
        let changed = tracking.changes();
        Ok(ServerFile { tracking, changed })
    }
}

struct Kad {
    config: Arc<Ed2kKad>,
    identity: ([u8; 16], crate::ed2k::PeerCrypt),
    live: Mutex<Weak<kad::Node>>,
}
impl Kad {
    fn reserve(
        slot: &mut Weak<Self>,
        config: &Option<Arc<Ed2kKad>>,
        identity: ([u8; 16], crate::ed2k::PeerCrypt),
    ) -> Result<Option<Arc<Self>>> {
        let Some(config) = config else {
            return Ok(None);
        };
        if let Some(used) = slot.upgrade() {
            if !Arc::ptr_eq(&used.config, config) || used.identity != identity {
                return Err(Error::Conflict.into());
            }
            return Ok(Some(used));
        }
        let shared = Arc::new(Self {
            config: config.clone(),
            identity,
            live: Mutex::default(),
        });
        *slot = Arc::downgrade(&shared);
        Ok(Some(shared))
    }
}

// 限制同时查源、排队和下载的任务数。完成后的分享走上传调度。
const MAX_DOWNLOAD_TASKS: usize = 10;

pub(super) struct Pool {
    downloads: Arc<Semaphore>,
    server: Option<Arc<Server>>,
    kad: Weak<Kad>,
}
impl Default for Pool {
    fn default() -> Self {
        Self {
            downloads: Arc::new(Semaphore::new(MAX_DOWNLOAD_TASKS)),
            server: None,
            kad: Weak::new(),
        }
    }
}
pub(super) struct Services {
    pub downloads: Arc<Semaphore>,
    server: Option<Weak<Server>>,
    kad: Option<Arc<Kad>>,
}
impl Pool {
    pub fn reserve(&mut self, cfg: &Ed2kConfig) -> Result<Services> {
        let identity = (cfg.connection.user_hash, cfg.connection.crypt);
        let kad = Kad::reserve(&mut self.kad, &cfg.kad, identity)?;
        let server = if let Some(config) = &cfg.server {
            if let Some(current) = &self.server
                && !Arc::ptr_eq(&current.config, config)
            {
                // 仍有任务使用旧配置时，不能把它们的文件哈希发给另一个 Server。
                if Arc::weak_count(current) > 0 {
                    return Err(Error::Conflict.into());
                }
                self.server = None;
            }
            let service = self.server.get_or_insert_with(|| {
                Arc::new(Server {
                    config: config.clone(),
                    live: Mutex::default(),
                })
            });
            Some(Arc::downgrade(service))
        } else {
            None
        };
        Ok(Services {
            downloads: self.downloads.clone(),
            server,
            kad,
        })
    }
}

impl Kad {
    async fn open(&self, h: &EngineHandle) -> Result<Arc<kad::Node>> {
        let mut saved = self.live.lock().await;
        if let Some(node) = saved.upgrade() {
            if !node.is_closed() {
                return Ok(node);
            }
            node.shutdown().await;
        }
        let c = &self.config;
        let node = Arc::new(kad::Node::bind(h, c.local, c.settings.clone()).await?);
        *saved = Arc::downgrade(&node);
        Ok(node)
    }
}

pub(super) struct ServerFile {
    pub tracking: Arc<server::Tracking>,
    pub changed: watch::Receiver<()>,
}
pub(super) struct KadFile {
    pub tracking: Arc<kad::Tracking>,
    pub report: Option<kad::SourceReport>,
    pub node: Arc<kad::Node>,
}
#[derive(Default)]
pub(super) struct Files {
    pub server: Option<ServerFile>,
    pub kad: Option<KadFile>,
}

impl Services {
    async fn server(
        &self,
        h: &EngineHandle,
        task: &Task,
        cfg: &Ed2kConfig,
    ) -> Result<Option<ServerFile>> {
        let Some(server) = &self.server else {
            return Ok(None);
        };
        let server = server.upgrade().ok_or(Error::Closed)?;
        if h.ed_servers
            .borrow()
            .as_ref()
            .unwrap_or(&server.config.settings.servers)
            .is_empty()
        {
            return Ok(None);
        }
        server.discover(h, task, cfg.allow.clone()).await.map(Some)
    }
    async fn kad(
        &self,
        h: &EngineHandle,
        task: &Task,
        cfg: &Ed2kConfig,
    ) -> Result<Option<KadFile>> {
        let Some(slot) = &self.kad else {
            return Ok(None);
        };
        let node = slot.open(h).await?;
        let c = cfg.connection;
        let tracking = Arc::new(
            node.track_with_crypt(task, c.user_hash, cfg.allow.clone(), c.crypt)
                .await?,
        );
        Ok(Some(KadFile {
            tracking,
            report: None,
            node,
        }))
    }
    /// 分开登记。一个端口暂时不可用时，另一项服务和显式直连仍能启动。
    pub async fn activate(
        &self,
        files: &mut Files,
        h: &EngineHandle,
        task: &Task,
        cfg: &Ed2kConfig,
    ) -> Option<Ed2kError> {
        let mut error = None;
        if files.server.is_none() {
            match self.server(h, task, cfg).await {
                Ok(s) => files.server = s,
                Err(e) => error = Some(e),
            }
        }
        if files.kad.is_none() {
            match self.kad(h, task, cfg).await {
                Ok(k) => files.kad = k,
                Err(e) => error = Some(e),
            }
        }
        error
    }
}
