//! 同一配置的任务共享端口。只在有权启动发现或传输时绑定，旧网络的句柄不能继续使用。
use crate::{
    EngineHandle,
    bt::{BtError, PeerPolicy, UtpEndpoint, dht},
};
use std::net::{SocketAddr, SocketAddrV4};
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

pub struct BtUtp {
    local: SocketAddr,
    secondary: Option<SocketAddr>,
    allow: PeerPolicy,
    ports: [Mutex<Option<UtpEndpoint>>; 2],
    pub(super) tcp_first: bool,
    pub(super) allow_invites: bool,
    preferred: Option<std::num::NonZeroU16>,
}

impl BtUtp {
    pub fn new(local: SocketAddr, allow: PeerPolicy) -> Self {
        Self {
            local,
            allow,
            secondary: None,
            ports: Default::default(),
            tcp_first: false,
            allow_invites: false,
            preferred: None,
        }
    }

    /// 优先使用 TCP。仅在建连失败时用共享 µTP 端口再试一次。
    pub fn after_tcp(local: SocketAddr, allow: PeerPolicy) -> Self {
        Self {
            tcp_first: true,
            ..Self::new(local, allow)
        }
    }

    /// 使用同一个通告配置和授权策略，按对端地址族延迟绑定独立的 UDP 端口。
    pub fn after_tcp_dual_stack(
        v4: SocketAddrV4,
        v6: std::net::SocketAddrV6,
        allow: PeerPolicy,
    ) -> Self {
        Self {
            secondary: Some(v6.into()),
            ..Self::after_tcp(v4.into(), allow)
        }
    }

    pub(in crate::runtime) fn families(&self) -> impl Iterator<Item = bool> + '_ {
        std::iter::once(self.local)
            .chain(self.secondary)
            .map(|addr| addr.is_ipv6())
    }

    pub(in crate::runtime) async fn bind_listeners(&self, h: &EngineHandle) {
        for v6 in self.families() {
            let _ = self.endpoint_for(h, v6).await;
        }
    }

    /// 允许已握手的共同邻居发起 BEP 55 会合。默认只处理本机主动请求的答复。
    pub fn accept_holepunches(mut self) -> Self {
        self.allow_invites = true;
        self
    }

    /// 优先绑定通告端口。若该端口不可用，仅出站可回退到原本的本地地址。
    pub fn prefer_port(mut self, port: std::num::NonZeroU16) -> Self {
        self.preferred = Some(port);
        self
    }

    /// 仅出站回退到临时端口时，不能向 B 声明本机仍可从原端口参与会合。
    pub(super) async fn exchange_port(
        &self,
        port: Option<std::num::NonZeroU16>,
    ) -> Option<std::num::NonZeroU16> {
        if self.allow_invites && port.is_some() && self.preferred == port {
            // 扩展握手共用一个端口字段，不能用一个地址族的绑定证明另一族可达。
            for v6 in self.families() {
                if self.bound_for(v6).await.is_none() {
                    return None;
                }
            }
        }
        port
    }

    pub(in crate::runtime) fn accepts(&self, endpoint: &UtpEndpoint) -> bool {
        self.preferred
            .is_none_or(|port| port.get() == endpoint.local_addr().port())
    }

    pub(in crate::runtime) async fn bound(&self) -> Option<SocketAddr> {
        for v6 in self.families() {
            if let Some(addr) = self.bound_for(v6).await {
                return Some(addr);
            }
        }
        None
    }

    async fn bound_for(&self, v6: bool) -> Option<SocketAddr> {
        self.ports[usize::from(v6)]
            .lock()
            .await
            .as_ref()
            .filter(|ep| !ep.is_closed() && self.accepts(ep))
            .map(UtpEndpoint::local_addr)
    }

    pub(in crate::runtime) async fn endpoint(
        &self,
        h: &EngineHandle,
    ) -> Result<UtpEndpoint, BtError> {
        self.endpoint_for(h, self.local.is_ipv6()).await
    }

    pub(in crate::runtime) async fn endpoint_for(
        &self,
        h: &EngineHandle,
        v6: bool,
    ) -> Result<UtpEndpoint, BtError> {
        let local = if self.local.is_ipv6() == v6 {
            self.local
        } else {
            self.secondary
                .ok_or(BtError::Io(std::io::ErrorKind::AddrNotAvailable))?
        };
        let mut saved = self.ports[usize::from(v6)].lock().await;
        if let Some(port) = saved.as_ref() {
            if port.check(&h.network()).is_ok() {
                return Ok(port.clone());
            }
            // 另一引擎的存活端口不会被此调用关闭。
            if !port.is_closed() {
                return Err(crate::Error::Conflict.into());
            }
            port.shutdown().await;
        }
        let mut preferred = local;
        if let Some(port) = self.preferred {
            preferred.set_port(port.get());
        }
        let port = match UtpEndpoint::bind(h, preferred, self.allow.clone()).await {
            Err(BtError::Io(_)) if preferred != local => {
                UtpEndpoint::bind(h, local, self.allow.clone()).await?
            }
            result => result?,
        };
        *saved = Some(port.clone());
        Ok(port)
    }
}
