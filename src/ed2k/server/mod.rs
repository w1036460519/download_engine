//! E2.1 共享 ED2K Server 会话。调用方显式批准每个直连地址，不自动导入列表或跟随重定向。
mod callback;
mod catalog;
mod invitation;
pub use invitation::CallbackOffer;
pub(in crate::ed2k) use invitation::Reply;
mod driver;
mod exchange;
mod tracking;
mod transport;
mod wire;
use catalog::Catalog;
pub(super) use tracking::Approval;
pub use tracking::{Endpoint, Peer, PeerPolicy, Publication, Report, Tracking};

use super::{Ed2kError, PeerCrypt, Result};
use crate::{EngineHandle, Error, network::address_ok};
use std::{
    collections::{HashMap, HashSet},
    net::SocketAddrV4,
    num::{NonZeroU16, NonZeroU32},
    sync::Arc,
    time::Duration,
};
use tokio::{sync::watch, time::Instant};
use tokio_util::sync::CancellationToken;

/// 只接受已由上层选定的 IPv4 地址。身份和监听端口应与 Peer 握手使用的值一致。
#[derive(Clone)]
pub struct Settings {
    pub user_hash: [u8; 16],          // 本机用户标识，不可全零
    pub port: NonZeroU16,             // 对外公布的本机 TCP 端口
    pub servers: Vec<SocketAddrV4>,   // 按优先顺序提供 1 到 64 个地址，去重后轮询
    pub allow: PeerPolicy,            // 每次拨号前同步复核，不可阻塞
    pub keep_alive: Option<Duration>, // 空闲保活间隔，至少一分钟，None 关闭
}

/// Server 传输方式与登录时公告的 Peer 能力相互独立。
#[derive(Clone, Default)]
pub struct Policy {
    /// 本机 Peer 能力。默认支持两种握手，要求混淆或禁用时也约束此客户端的来源和回调。
    pub peer_crypt: PeerCrypt,
    /// 以 Settings 中的常规地址为键。登记后只拨此 IP 的指定混淆端口，失败也不改拨明文。
    pub obfuscated_ports: HashMap<SocketAddrV4, NonZeroU16>,
    /// 开启时每个候选都必须提供混淆端口，否则启动返回 InvalidInput。
    pub require_obfuscation: bool,
}

#[derive(Clone, Copy)]
struct Target {
    server: SocketAddrV4, // Hello 与 Low ID 使用的常规地址
    remote: SocketAddrV4, // 上层明确批准的传输端点
    obfuscated: bool,
}

impl Settings {
    fn targets(&mut self, policy: &Policy) -> Result<Vec<Target>> {
        if self.user_hash == [0; 16]
            || !(1..=64).contains(&self.servers.len())
            || self.servers.iter().any(|&a| !address_ok(a.into()))
            || self.keep_alive.is_some_and(|d| {
                d < Duration::from_secs(60) || Instant::now().checked_add(d).is_none()
            })
        {
            return Err(Error::InvalidInput.into());
        }
        let mut seen = HashSet::new();
        self.servers.retain(|&a| seen.insert(a));
        policy.targets(&self.servers)
    }
    pub(crate) fn validate(&self, policy: &Policy) -> Result<()> {
        self.clone().targets(policy).map(|_| ())
    }
}

impl Policy {
    fn targets(&self, servers: &[SocketAddrV4]) -> Result<Vec<Target>> {
        let approved: HashSet<_> = servers.iter().copied().collect();
        if self.obfuscated_ports.keys().any(|a| !approved.contains(a)) {
            return Err(Error::InvalidInput.into());
        }
        let mut used = HashSet::new();
        servers
            .iter()
            .map(|&server| {
                let port = self.obfuscated_ports.get(&server);
                let remote = port.map_or(server, |p| SocketAddrV4::new(*server.ip(), p.get()));
                if (self.require_obfuscation && port.is_none())
                    || (remote != server && approved.contains(&remote))
                    || !used.insert(remote)
                {
                    return Err(Error::InvalidInput.into());
                }
                Ok(Target {
                    server,
                    remote,
                    obfuscated: port.is_some(),
                })
            })
            .collect()
    }
}

/// 由对方报告的即时规模。不能用于分配内存或授权。
#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub struct Statistics {
    pub users: u32, // 在线用户数
    pub files: u32, // 文件数
}

/// 一次有效登录的只读快照。重连后上一代的 ID、能力和统计全部失效。
#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub struct Session {
    pub server: SocketAddrV4,           // 用于 Hello 和 Low ID 的常规地址
    pub remote: SocketAddrV4,           // 实际拨号地址
    pub obfuscated: bool,               // 本连接是否已完成 Server 混淆协商
    pub generation: u64,                // 进程内唯一的连接编号
    pub since: Instant,                 // 首次取得有效 ID 的时间
    pub id: NonZeroU32,                 // 最近一次分配的客户端 ID
    pub flags: u32,                     // 对端声称的 TCP 能力，旧式回复为零
    pub statistics: Option<Statistics>, // 尚未收到状态报文时为空
}

impl Session {
    /// Low ID 只在所属 Server 有意义，不能当成可直拨地址。
    pub fn low_id(&self) -> bool {
        self.id.get() < 1 << 24
    }
}

/// 最新状态覆盖旧状态。只有 Online 携带有效的登录上下文。
#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub enum State {
    Starting,                  // 驱动已登记，尚未选址
    Paused,                    // 上层暂停生效，未占连接额度
    Connecting(SocketAddrV4),  // 已准入，等待 TCP 建连
    Negotiating(SocketAddrV4), // 在已批准的混淆端口等待握手
    LoggingIn(SocketAddrV4),   // 等待登录预算或有效的 ID
    Online(Session),           // 已登录，仅在本连接有效
    Waiting {
        server: SocketAddrV4, // 最早可以重新检查的地址
        reason: Ed2kError,    // 该地址上次未能继续的原因
        retry_at: Instant,    // 资源或策略变化可提前唤醒本地等待
    },
    Closed, // 驱动已退出，需要重新启动
}

struct Stop(CancellationToken);

impl Drop for Stop {
    fn drop(&mut self) {
        self.0.cancel();
    }
}

/// 克隆共享一个驱动。最后一个句柄释放即请求停止，单独的状态订阅不保活。
#[derive(Clone)]
pub struct Client {
    catalog: Arc<Catalog>,            // 只登记上层明确选择的任务
    network: crate::network::Network, // 隔离不同引擎的任务
    stop: Arc<Stop>,                  // 最后一个持有者负责撤销
    state: watch::Receiver<State>,    // 仅读取最新快照
}

/// 不持有驱动的使用权。慢订阅者只收到最新快照，无法阻塞驱动发布状态。
pub struct Subscription(watch::Receiver<State>);

impl Subscription {
    /// 首次返回当前状态，后续等待变更。驱动退出且末次状态已读时返回 None。
    pub async fn next(&mut self) -> Option<State> {
        self.0.changed().await.ok()?;
        Some(*self.0.borrow_and_update())
    }
}

impl Client {
    /// 每个引擎只启动一个 Server 驱动，返回后异步登录。换网、离线、禁用 P2P 或切换代理后须重新授权启动。
    /// 身份、地址或保活间隔无效返回 InvalidInput，重复登记返回 Capacity，禁止直连返回 Policy。
    /// 释放最后一个句柄会请求退出，需要确认释放时调用 shutdown。
    pub async fn start(handle: &EngineHandle, settings: Settings) -> Result<Self> {
        Self::start_with_policy(handle, settings, Policy::default()).await
    }

    /// 显式指定 Server 端口与本机 Peer 策略。未知地址、冲突映射或强制模式缺失端口均在登记前拒绝。
    /// 每次拨号都复核常规地址和实际目标。不会采用 Server 下发的新端口。
    pub async fn start_with_policy(
        handle: &EngineHandle,
        settings: Settings,
        policy: Policy,
    ) -> Result<Self> {
        Self::start_inner(handle, settings, policy, None).await
    }

    pub(crate) async fn start_managed(
        handle: &EngineHandle,
        mut settings: Settings,
        policy: Policy,
    ) -> Result<Self> {
        let mut updates = handle.ed_servers.subscribe();
        if let Some(servers) = updates.borrow_and_update().as_ref() {
            settings.servers.clone_from(servers);
        }
        Self::start_inner(handle, settings, policy, Some(updates)).await
    }

    async fn start_inner(
        handle: &EngineHandle,
        mut settings: Settings,
        policy: Policy,
        updates: Option<driver::Updates>,
    ) -> Result<Self> {
        let targets = settings.targets(&policy)?;
        let catalog = Arc::new(Catalog::new(
            settings.user_hash,
            settings.port,
            policy.peer_crypt,
        ));
        let workers = handle.crypto.clone();
        let lease = handle.server_lease(&catalog).await?;
        let stop = Arc::new(Stop(lease.cancel.clone()));
        let bandwidth = handle.bandwidth();
        let (tx, state) = watch::channel(State::Starting);
        let active = catalog.clone();
        tokio::spawn(async move {
            driver::run(
                &lease,
                &settings,
                (targets, policy, updates),
                &bandwidth,
                &tx,
                &active,
                &workers,
            )
            .await;
            drop(lease);
            tx.send_replace(State::Closed);
        });
        Ok(Self {
            stop,
            state,
            catalog,
            network: handle.network(),
        })
    }

    /// 返回当前状态。状态快照不构成拨号或发送授权。
    pub fn snapshot(&self) -> State {
        if self.state.has_changed().is_err() {
            State::Closed
        } else {
            *self.state.borrow()
        }
    }

    /// 独立订阅最新状态。无需显式取消，丢弃订阅即可。
    pub fn subscribe(&self) -> Subscription {
        let mut state = self.state.clone();
        state.mark_changed();
        Subscription(state)
    }

    /// 停止所有克隆共用的驱动，等待套接字和引擎登记释放。可重复调用。
    pub async fn shutdown(&self) {
        self.stop.0.cancel();
        let mut state = self.state.clone();
        let _ = state.wait_for(|s| *s == State::Closed).await;
    }
}
