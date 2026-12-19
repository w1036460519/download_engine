//! 逐文件显式启用来源交换。只发布当前亲自连接且同意供片的节点，不转发来源列表里的第三方传闻。
mod session;
mod wire;
use super::{
    Candidate, Config, Error, Hash, PeerPolicy, Result, Task, link::MAX_SOURCES, sources::Route,
};
use crate::{
    Protocol,
    network::{Source, ipv4_scope},
};
pub(super) use session::Session;
use std::{
    collections::HashMap,
    net::{SocketAddr, SocketAddrV4 as Addr},
    num::NonZeroU16,
    sync::{Arc, Mutex, Weak},
    time::Duration,
};
use tokio::time::Instant;
use tokio_util::sync::CancellationToken;

const PER_PEER: Duration = Duration::from_secs(40 * 60);
const PER_FILE: Duration = Duration::from_secs(5 * 60);
const LIFETIME: Duration = Duration::from_secs(30 * 60);
const MAX_REPLY: usize = 50;

#[derive(Clone, Copy)]
struct Item {
    addr: Addr,         // 仅包含可直接连接的 IPv4 地址
    user: Option<Hash>, // 旧版 SX1 可能没有用户哈希
    crypt: u8,          // 对端声明的混淆选项
}

#[derive(Clone)]
struct Lead {
    item: Item,               // 未经本机握手验证的地址
    reporter: Addr,           // 来源策略同时检查引荐方
    grant: CancellationToken, // 仅在本轮任务和网络有效
    until: Instant,           // 接收时开始计时
}

#[derive(Default)]
struct Index {
    leads: Vec<Lead>,                  // 按端点及非空用户哈希去重
    live: HashMap<Source, Weak<Item>>, // 连接退出时立即失去转发资格
}

struct Access {
    user: Hash,              // 登记时指定的本机身份
    port: NonZeroU16,        // 本机声明的 TCP 监听端口
    allow: PeerPolicy,       // 不在索引锁内调用
    stop: CancellationToken, // 丢弃登记后既有候选也不可再用
    index: Mutex<Index>,     // 收取与转发严格分离
}

impl Access {
    fn accepts(&self, addr: Addr) -> bool {
        !self.stop.is_cancelled() && (self.allow)(addr)
    }
    fn valid(&self, lead: &Lead) -> bool {
        lead.until > Instant::now()
            && !lead.grant.is_cancelled()
            && self.accepts(lead.reporter)
            && self.accepts(lead.item.addr)
    }
}

#[derive(Default)]
pub(super) struct Book {
    owner: Mutex<Weak<Access>>,   // 文件实例不延长登记生命周期
    next: Mutex<Option<Instant>>, // 重新启用不能绕过同文件限频
}

// 跨文件限制同一 Peer 的收发频率。满表不驱逐未到期记录。
#[derive(Default, Clone)]
pub(super) struct Pacing(Arc<Mutex<HashMap<(Addr, bool), Instant>>>);
impl Pacing {
    fn claim(&self, addr: Addr, reply: bool) -> bool {
        let now = Instant::now();
        let mut clocks = self.0.lock().unwrap();
        if clocks.get(&(addr, reply)).is_some_and(|&at| at > now) {
            return false;
        }
        if clocks.len() >= 8192 {
            clocks.retain(|_, at| *at > now);
            if clocks.len() >= 8192 {
                return false;
            }
        }
        clocks.insert((addr, reply), now + PER_PEER);
        true
    }
}

/// 单个任务的来源交换登记。保留此句柄才允许协商、请求和回复，丢弃即撤销。
#[must_use]
pub struct Exchange {
    _task: Task,         // 登记有效期内保留文件实例
    access: Arc<Access>, // 关闭时撤销所有由本次登记产生的候选
}
impl Drop for Exchange {
    fn drop(&mut self) {
        self.access.stop.cancel();
    }
}

impl Task {
    /// 为之后的连接启用 SX2 和基础 SX1。config 提供本机用户和端口，allow 审核收发双方及候选地址。
    /// 只有本任务已授权分享时才转发同文件邻居。返回登记句柄，重复启用返回 Busy。
    pub async fn source_exchange(&self, config: Config, allow: PeerPolicy) -> Result<Exchange> {
        if config.user_hash == [0; 16] {
            return Err(Error::InvalidInput.into());
        }
        self.h.ed2k_task(self.id).await?;
        let mut owner = self.exchange().owner.lock().unwrap();
        if owner.upgrade().is_some_and(|old| !old.stop.is_cancelled()) {
            return Err(Error::Busy.into());
        }
        let access = Arc::new(Access {
            user: config.user_hash,
            port: config.port,
            allow,
            stop: CancellationToken::new(),
            index: Mutex::default(),
        });
        *owner = Arc::downgrade(&access);
        Ok(Exchange {
            _task: self.clone(),
            access,
        })
    }
}

impl Book {
    fn active(&self) -> Option<Arc<Access>> {
        self.owner
            .lock()
            .unwrap()
            .upgrade()
            .filter(|a| !a.stop.is_cancelled())
    }
    pub fn open(&self, config: Config, remote: SocketAddr) -> Option<Session> {
        let access = self.active()?;
        let SocketAddr::V4(addr) = remote else {
            return None;
        };
        if access.user != config.user_hash || access.port != config.port || !access.accepts(addr) {
            return None;
        }
        Some(Session::new(access, addr))
    }
    pub fn candidates(&self, task: &Task, config: Config) -> Result<Vec<Candidate>> {
        let Some(access) = self.active() else {
            return Ok(Vec::new());
        };
        if access.user != config.user_hash || access.port != config.port {
            return Err(Error::Conflict.into());
        }
        let leads = access.index.lock().unwrap().leads.clone();
        Ok(leads
            .into_iter()
            .filter(|lead| access.valid(lead))
            .filter_map(|lead| {
                if matches!((config.expected_user,lead.item.user),(Some(a),Some(b)) if a!=b) {
                    return None;
                }
                Some(Candidate::new(
                    task,
                    lead.item.addr,
                    config,
                    Route::Exchange(Approval {
                        access: access.clone(),
                        lead,
                    }),
                ))
            })
            .collect())
    }
}

pub(super) struct Approval {
    access: Arc<Access>, // 保留策略但不能使已关闭的登记恢复
    lead: Lead,          // 按原始报告者和本次任务授权验证
}
impl Approval {
    pub fn options(&self) -> u8 {
        self.lead.item.crypt
    }
    pub fn user(&self) -> Option<Hash> {
        self.lead.item.user
    }
    pub fn valid(&self, addr: SocketAddr) -> bool {
        addr == SocketAddr::V4(self.lead.item.addr) && self.access.valid(&self.lead)
    }
}
