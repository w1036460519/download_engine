//! 服务随最后一个使用者释放。任务独立登记，换网时不得把旧候选带进新会话。
use super::{Ed2kConfig, Result, Task};
use crate::{
    EngineHandle, Error,
    ed2k::{Ed2kError, kad, server},
};
use std::{
    net::SocketAddrV4,
    sync::{Arc, Weak},
};
use tokio::sync::{Mutex, watch};

pub struct Ed2kServer {
    pub settings: server::Settings,
    pub policy: server::Policy,
}
pub struct Ed2kKad {
    pub local: SocketAddrV4,
    pub settings: kad::Settings,
}

struct Slot<C, T> {
    config: Arc<C>,
    identity: ([u8; 16], crate::ed2k::PeerCrypt),
    live: Mutex<Weak<T>>,
}
impl<C, T> Slot<C, T> {
    fn reserve(
        slot: &mut Weak<Self>,
        config: &Option<Arc<C>>,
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

type Server = Slot<Ed2kServer, server::Client>;
type Kad = Slot<Ed2kKad, kad::Node>;

#[derive(Default)]
pub(super) struct Pool {
    server: Weak<Server>,
    kad: Weak<Kad>,
}
pub(super) struct Services {
    server: Option<Arc<Server>>,
    kad: Option<Arc<Kad>>,
}
impl Pool {
    pub fn reserve(&mut self, cfg: &Ed2kConfig) -> Result<Services> {
        let identity = (cfg.connection.user_hash, cfg.connection.crypt);
        Ok(Services {
            server: Slot::reserve(&mut self.server, &cfg.server, identity)?,
            kad: Slot::reserve(&mut self.kad, &cfg.kad, identity)?,
        })
    }
}

impl Server {
    async fn open(&self, h: &EngineHandle) -> Result<Arc<server::Client>> {
        let mut saved = self.live.lock().await;
        if let Some(client) = saved.upgrade() {
            if client.snapshot() != server::State::Closed {
                return Ok(client);
            }
            client.shutdown().await;
        }
        let c = &self.config;
        let client = Arc::new(
            server::Client::start_with_policy(h, c.settings.clone(), c.policy.clone()).await?,
        );
        *saved = Arc::downgrade(&client);
        Ok(client)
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
    pub client: Arc<server::Client>,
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
        let Some(slot) = &self.server else {
            return Ok(None);
        };
        let client = slot.open(h).await?;
        let tracking = Arc::new(client.track(task, cfg.allow.clone()).await?);
        let changed = tracking.changes();
        Ok(Some(ServerFile {
            tracking,
            changed,
            client,
        }))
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
