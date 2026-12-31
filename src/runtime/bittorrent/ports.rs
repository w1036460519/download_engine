//! 同一配置的任务共享端口。只在有权启动发现或传输时绑定，旧网络的句柄不能继续使用。
use crate::{
    EngineHandle,
    bt::{PeerPolicy, dht},
};
use std::net::SocketAddrV4;
use tokio::sync::Mutex;

pub struct BtDht {
    local: SocketAddrV4,
    settings: dht::Settings,
    node: Mutex<Option<dht::Node>>,
}
impl BtDht {
    pub fn new(local: SocketAddrV4, settings: dht::Settings) -> Self {
        Self {
            local,
            settings,
            node: Mutex::new(None),
        }
    }

    pub(super) fn peer_id(&self) -> [u8; 20] {
        self.settings.peer_id
    }

    pub(super) fn peer_policy(&self) -> PeerPolicy {
        self.settings.peer.clone()
    }

    pub(super) async fn node(&self, h: &EngineHandle) -> Result<dht::Node, dht::Failure> {
        let mut saved = self.node.lock().await;
        if let Some(node) = saved.as_ref() {
            if node.peer_id().is_ok() {
                return Ok(node.clone());
            }
            node.shutdown().await;
        }
        let node = dht::Node::bind(h, self.local, self.settings.clone()).await?;
        *saved = Some(node.clone());
        Ok(node)
    }
}
