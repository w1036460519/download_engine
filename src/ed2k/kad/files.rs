//! 一个任务一个登记。来源按授权代次、实际端点和用户哈希绑定，重询时间按文件计。
mod exchange;
use super::{
    Addr, Id, Lookup, Node,
    wire::source::{Kind, Record},
};
pub use crate::ed2k::PeerPolicy;
use crate::{
    Error,
    ed2k::{Candidate, Config, Ed2kError, Result, Task, sources::Route},
    network::NetworkError,
};
use exchange::Work;
use std::{collections::HashMap, net::SocketAddr, sync::Arc, time::Duration};
use tokio::time::{Instant, timeout_at};
use tokio_util::sync::CancellationToken;

const REQUERY: Duration = Duration::from_secs(300);
const REPUBLISH: Duration = Duration::from_secs(4 * 3600);
const BACKOFF: Duration = Duration::from_secs(60);
const MAX_CLOCKS: usize = 8192;

// 同一发布路径遵守正常续期间隔。已验证的路径改变后，仍保留最小重试间隔。
struct Clock {
    due: Instant,
    earliest: Instant,
    kind: Option<Kind>,
}

#[derive(Default)]
pub(super) struct Files {
    user: Option<Id>,                // 当前端口只允许一种 ED2K 用户身份
    due: HashMap<(Id, bool), Clock>, // 查源和发布各自限频，重新登记无法绕过
}

impl Files {
    // 文件登记和主动探测共用同一个 ED2K 身份，不能借用其他用户的回连证据。
    pub(super) fn bind_user(&mut self, user: Id) -> Result<()> {
        if self.user.is_some_and(|v| v != user) {
            return Err(Error::Conflict.into());
        }
        self.user = Some(user);
        Ok(())
    }

    fn due(&self, key: (Id, bool), kind: Option<Kind>) -> Option<Instant> {
        let clock = self.due.get(&key)?;
        Some(if clock.kind == kind {
            clock.due
        } else {
            clock.earliest
        })
    }

    fn begin(&mut self, key: (Id, bool), kind: Option<Kind>) -> Result<()> {
        let now = Instant::now();
        if let Some(due) = self.due(key, kind)
            && due > now
        {
            return Err(NetworkError::RetryAt(due).into());
        }
        if self.due.len() >= MAX_CLOCKS {
            self.due.retain(|_, clock| clock.due > now);
            if self.due.len() >= MAX_CLOCKS {
                return Err(NetworkError::Capacity.into());
            }
        }
        // 先预留下限，取消、丢包和失败都不会形成紧密重试循环。
        self.due.insert(
            key,
            Clock {
                due: now + BACKOFF,
                earliest: now + BACKOFF,
                kind,
            },
        );
        Ok(())
    }
}

/// 直连候选。仅供原任务在当前登记和授权期间使用。
#[derive(Clone)]
pub struct Peer {
    record: Record,
    owner: Arc<()>,
    grant: CancellationToken,
    until: Instant,
}
impl Peer {
    /// 来源声明的 TCP 地址，不能用作身份凭证。
    pub fn address(&self) -> Addr {
        self.record.address
    }
    /// 后续 TCP 握手必须返回的用户哈希。
    pub fn user_hash(&self) -> Id {
        self.record.user
    }
}

/// 本轮实际执行的文件操作。
#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub enum Action {
    Search,  // 查找下载来源
    Publish, // 发布获准分享的本机来源
}

/// 一轮文件查源或发布的结果。对方确认收录后仍不能保证有效期内一直在线。
pub struct SourceReport {
    pub highest_load: Option<u8>, // 已确认的索引中最高负载百分比，查源时为空
    pub action: Action,
    pub callbacks: Vec<super::Callback>, // 回调候选与直拨来源分开，不能隐式直连
    pub peers: Vec<Peer>,                // 查源返回的候选，按地址和用户去重
    pub requests: usize,                 // 实际发出的文件请求数，不含节点路由查询
    pub responses: usize,                // 回答查询或确认发布的节点数
    pub next: Instant,                   // 同一文件同一操作的最早重试时间
}

/// 显式登记本机任务。查源与发布分别触发，丢弃时撤销候选和在途授权。
#[must_use]
pub struct Tracking {
    pub(super) node: Node,
    pub(super) task: Task,
    pub(super) user: Id,
    pub(super) crypt: crate::ed2k::PeerCrypt,
    pub(super) allow: PeerPolicy,
    pub(super) owner: Arc<()>,
}
impl Drop for Tracking {
    fn drop(&mut self) {
        if let Some(core) = self.node.0.core.upgrade() {
            core.lease.unregister(self.task.id);
        }
    }
}

impl Node {
    /// 为当前引擎的任务建立授权。登记本身不会发送文件信息。用户哈希必须与实际 ED2K 连接一致。
    pub async fn track(&self, task: &Task, user_hash: Id, allow: PeerPolicy) -> Result<Tracking> {
        self.track_with_crypt(task, user_hash, allow, Default::default())
            .await
    }

    /// 显式选择本机文件来源通告中的 TCP 混淆选项。调用方须为该监听端口使用一致的接入策略。
    pub async fn track_with_crypt(
        &self,
        task: &Task,
        user_hash: Id,
        allow: PeerPolicy,
        crypt: crate::ed2k::PeerCrypt,
    ) -> Result<Tracking> {
        let core = self.core()?;
        if !core.network.same(&task.h.network()) {
            return Err(Error::Conflict.into());
        }
        if user_hash == [0; 16] || task.file.hash == [0; 16] || task.file.size == 0 {
            return Err(Error::InvalidInput.into());
        }
        {
            let mut files = core.files.lock().unwrap();
            if files.user.is_some_and(|u| u != user_hash) {
                return Err(Error::Conflict.into());
            }
            core.lease.register(task.id, task.file.size)?;
            files.user = Some(user_hash);
        }
        drop(core);
        let tracking = Tracking {
            node: self.clone(),
            task: task.clone(),
            user: user_hash,
            crypt,
            allow,
            owner: Arc::new(()),
        };
        task.h.ed2k_task(task.id).await?;
        self.core()?;
        Ok(tracking)
    }
}

impl Tracking {
    // 等待时不长期持有套接字引用、查询额度和任务传输槽。
    fn schedule(&self) -> Result<Option<(Instant, bool)>> {
        let core = self.node.core()?;
        let [query, publish] = core.lease.permissions(self.task.id)?;
        let kind = if publish {
            self.publication(&core).ok().map(|(k, _)| k)
        } else {
            None
        };
        let publish = kind.is_some();
        let now = Instant::now();
        let files = core.files.lock().unwrap();
        Ok([(false, query), (true, publish)]
            .into_iter()
            .filter(|(_, enabled)| *enabled)
            .map(|(publish, _)| {
                (
                    files
                        .due(
                            (self.task.file.hash, publish),
                            if publish { kind } else { None },
                        )
                        .unwrap_or(now),
                    publish,
                )
            })
            .min())
    }

    /// 等待最早到期且获准的一项操作并执行。上层循环调用以维持发现与续发。
    /// 首片提交后可提前发布，暂停等待不占拨号额度，任务删除或网络换代结束等待。
    pub async fn next(&self, deadline: Instant) -> Result<SourceReport> {
        let mut changed = self.task.h.network().changes();
        loop {
            if deadline <= Instant::now() {
                return Err(Ed2kError::Timeout);
            }
            let wake = match self.schedule()? {
                Some((at, publish)) if at <= Instant::now() => {
                    match self.execute(publish, deadline).await {
                        Err(
                            Ed2kError::Kernel(Error::Busy)
                            | Ed2kError::Network(NetworkError::Capacity),
                        ) => Instant::now() + Duration::from_millis(200),
                        Err(Ed2kError::Network(NetworkError::RetryAt(_))) => continue,
                        result => return result,
                    }
                }
                Some((at, _)) => at,
                None => deadline,
            };
            tokio::select! {
                _=self.node.0.close.cancelled()=>return Err(Ed2kError::Cancelled),
                result=changed.changed()=>result.map_err(|_|Ed2kError::Cancelled)?,
                _=tokio::time::sleep_until(wake.min(deadline))=>{},
            }
        }
    }

    /// 主动查找一个文件。授权撤销、任务完成、过期及地址策略变化均会使候选失效。
    pub async fn search(&self, deadline: Instant) -> Result<SourceReport> {
        self.execute(false, deadline).await
    }

    /// 发布本机已验证且仍获准分享的文件。需要近期 TCP 证据，或已启用且满足可达性条件的回调路径。
    pub async fn publish(&self, deadline: Instant) -> Result<SourceReport> {
        self.execute(true, deadline).await
    }

    async fn execute(&self, publish: bool, deadline: Instant) -> Result<SourceReport> {
        if deadline <= Instant::now() {
            return Err(Ed2kError::Timeout);
        }
        let core = self.node.core()?;
        let round = core.lease.file_round(self.task.id, publish)?;
        let publication = if publish {
            Some(self.publication(&core)?)
        } else {
            None
        };
        let target = self.task.file.hash;
        let lookup = Lookup::start(core, target)?;
        lookup
            .core
            .files
            .lock()
            .unwrap()
            .begin((target, publish), publication.map(|(k, _)| k))?;
        let work = Work {
            lookup,
            publication,
            size: self.task.file.size,
            user: self.user,
            crypt: self.crypt,
            owner: self.owner.clone(),
            allow: self.allow.clone(),
        };
        let stop = round.cancel.child_token();
        let _guard = stop.clone().drop_guard();
        tokio::spawn(async move {
            tokio::select!{
                biased;
                _=stop.cancelled()=>Err(Ed2kError::Cancelled),
                result=timeout_at(deadline,work.run(&round))=>result.map_err(|_|Ed2kError::Timeout)?,
            }
        }).await.map_err(|_|Ed2kError::Cancelled)?
    }

    /// 将候选交给原有 TCP 传输驱动。实际拨号前复核权限，握手不匹配则不请求文件。
    pub async fn connect(&self, peer: &Peer, config: Config, deadline: Instant) -> Result<()> {
        self.candidate(&self.task, peer, config)?
            .connect(deadline)
            .await
    }

    pub(in crate::ed2k) fn candidate(
        &self,
        task: &Task,
        peer: &Peer,
        config: Config,
    ) -> Result<Candidate> {
        if !task.same(&self.task)
            || config.user_hash != self.user
            || config.port.get() != self.node.0.local.tcp_port
            || config
                .expected_user
                .is_some_and(|user| user != peer.record.user)
        {
            return Err(Error::Conflict.into());
        }
        let addr = peer.record.address.into();
        let approval = Approval {
            peer: peer.clone(),
            allow: self.allow.clone(),
        };
        if !Arc::ptr_eq(&self.owner, &peer.owner) || !approval.valid(addr) {
            return Err(NetworkError::Policy.into());
        }
        Ok(Candidate::new(
            task,
            peer.record.address,
            config,
            Route::Kad(approval),
        ))
    }
}

pub(in crate::ed2k) struct Approval {
    peer: Peer,
    allow: PeerPolicy,
}
impl Approval {
    pub(in crate::ed2k) fn options(&self) -> u8 {
        self.peer.record.options
    }
    pub(in crate::ed2k) fn user(&self) -> Id {
        self.peer.record.user
    }
    pub(in crate::ed2k) fn valid(&self, addr: SocketAddr) -> bool {
        let p = &self.peer;
        addr == SocketAddr::V4(p.record.address)
            && !p.grant.is_cancelled()
            && Instant::now() < p.until
            && (self.allow)(p.record.address)
    }
}
