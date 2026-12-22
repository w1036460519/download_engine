//! BEP 11 对端交换。公开任务显式开启，绑定后新建的连接才可通告。
//! 只交换已通过握手的连接。来自网络的候选必须由应用选取并独立连接。
mod book;
mod channel;
mod punch;
pub(crate) use punch::Invitation;
pub(super) use punch::{request, serve as serve_punches};
#[cfg(test)]
mod tests;
mod wire;
use super::{
    BtError, Peer, PeerPolicy, Result, Swarm, Task,
    discovery::{Grant, Owner, Source},
};
use crate::{Error, TaskId, network::Network};
use book::Book;
pub(super) use channel::{Channel, serve};
use std::{
    net::SocketAddr,
    num::NonZeroU16,
    sync::{Arc, Mutex, Weak},
    time::Duration,
};
use tokio::{
    sync::watch,
    time::{Instant, timeout_at},
};
use tokio_util::sync::CancellationToken;

/// 按接收方的实际连接地址和拟公开的监听地址决定是否允许转发。策略应同步、快速且无副作用。
pub type ForwardPolicy = Arc<dyn Fn(SocketAddr, SocketAddr) -> bool + Send + Sync>;

/// 仅作用于当前公开任务。未提供监听端口时不在扩展握手中声明端口。
#[derive(Clone)]
pub struct Settings {
    pub peer_id: [u8; 20],        // 只加入本机标识一致的连接
    pub port: Option<NonZeroU16>, // 本机 BT 监听端口，不能填入临时出站端口
    pub peer: PeerPolicy,         // 接收引荐、生成候选及拨号前的地址筛选
    pub forward: ForwardPolicy,   // 独立控制向谁公开哪些地址
}

#[derive(Default)]
pub(super) struct Slot(Mutex<Weak<Core>>);

struct Core {
    quality: super::quality::Counters,
    punches: Option<bool>, // 未启用 µTP 时不协商打洞。被动邀请还要求宿主显式允许。
    settings: Settings,    // 用户为该任务提供的授权范围
    net: Network,          // 拨号及地址版本由公共网络管理器掌握
    task: TaskId,          // 只属于一个任务实例
    epoch: u64,            // 换网后原有会话不能继续转发
    stop: CancellationToken, // 撤销发现和从本会话建立的连接
    book: Mutex<Book>,     // 不持锁调用外部地址策略或等待网络
    topology: watch::Sender<()>, // 连接和协商变化，唤醒通告发送端
    changed: watch::Sender<()>, // 提示应用重新读取候选快照
}
impl Core {
    fn capacity(&self) -> Result<usize> {
        if self.stop.is_cancelled() {
            return Err(BtError::Cancelled);
        }
        Ok(self.net.pex_capacity(self.task, self.epoch)?)
    }
}

/// 公开任务的 PEX 开关与候选视图。丢弃后停止本次交换并撤销据此发起的连接。
/// 直接连接、Tracker 和 DHT 的独立授权不受影响。换网后需重新建立会话。
pub struct Session {
    task: Task,                   // 与候选使用相同的文件和分片授权
    core: Arc<Core>,              // 当前任务唯一的交换范围
    changed: watch::Receiver<()>, // 合并批量地址变更，不积压通知
}

impl Drop for Session {
    fn drop(&mut self) {
        self.core.stop.cancel();
        self.core.topology.send_replace(());
    }
}
impl Session {
    /// 为已经绑定元数据的公开任务开启交换。私有种子、删除中的任务、网络策略拒绝
    /// 或同一任务已有活动会话时失败。需在建立初始连接前调用。
    pub async fn new(task: &Task, settings: Settings) -> Result<Self> {
        Self::configured(task, settings, None).await
    }

    pub(super) async fn configured(
        task: &Task,
        settings: Settings,
        punches: Option<bool>,
    ) -> Result<Self> {
        if task.torrent().is_private() {
            return Err(BtError::Private);
        }
        if task.h.snapshot(task.id()).await?.task.deleting {
            return Err(Error::Deleting.into());
        }
        let net = task.h.network();
        let (epoch, stop) = net.bt_grant();
        net.pex_capacity(task.id(), epoch)?;
        let mut slot = task.pex().0.lock().unwrap();
        if slot
            .upgrade()
            .is_some_and(|c| !c.stop.is_cancelled() && c.epoch == epoch)
        {
            return Err(Error::Conflict.into());
        }
        let (tx, changed) = watch::channel(());
        let core = Arc::new(Core {
            quality: task.h.bt.quality.clone(),
            punches,
            settings,
            net,
            task: task.id(),
            epoch,
            stop,
            book: Default::default(),
            topology: watch::channel(()).0,
            changed: tx,
        });
        *slot = Arc::downgrade(&core);
        Ok(Self {
            task: task.clone(),
            core,
            changed,
        })
    }

    /// 读取两个寻址版本下当前未连接的候选。每个候选在五分钟内可用于发起连接，
    /// 最后一条引荐被撤回或网络换代后提前失效。重复读取不自动发起连接。
    pub fn peers(&self) -> Result<Vec<Peer>> {
        let limit = self.core.capacity()?;
        let settings = &self.core.settings;
        let (list, invitations) = {
            let mut book = self.core.book.lock().unwrap();
            (book.candidates(), book.punch.invitations())
        };
        let until = Instant::now() + Duration::from_secs(300);
        let invited = invitations
            .into_iter()
            .map(|(swarm, addr, ticket)| (swarm, addr, ticket.valid.clone(), Some(ticket)));
        Ok(invited
            .chain(list.into_iter().map(|(s, a, t)| (s, a, t, None)))
            .filter(|(_, a, _, _)| (settings.peer)(*a))
            .take(limit)
            .map(|(swarm, address, token, invitation)| {
                Peer::new(
                    Owner::Task(self.task.clone()),
                    swarm,
                    address,
                    self.core.epoch,
                    settings.peer_id,
                    Grant {
                        invitation,
                        source: Source::Pex,
                        remote: None,
                        until: Some(until),
                        session: self.core.stop.clone(),
                        referral: Some(token),
                        allow: settings.peer.clone(),
                    },
                )
            })
            .collect())
    }

    /// 等待候选或连接变化后返回完整快照，空列表也表示一次有效更新。
    /// 截止时间使用 Tokio 单调时钟。删除、换网或引擎关闭后返回错误。
    pub async fn next(&mut self, deadline: Instant) -> Result<Vec<Peer>> {
        if deadline <= Instant::now() {
            return Err(BtError::Timeout);
        }
        let mut network = self.core.net.changes();
        timeout_at(deadline, async {
            loop {
                let view = self.task.h.snapshot(self.task.id()).await?;
                if view.task.deleting {
                    return Err(Error::Deleting.into());
                }
                self.core.capacity()?;
                tokio::select! {
                    change=self.changed.changed()=>{
                        change.map_err(|_|BtError::Cancelled)?;
                        return self.peers();
                    }
                    change=network.changed()=>{change.map_err(|_|BtError::Cancelled)?;}
                }
            }
        })
        .await
        .map_err(|_| BtError::Timeout)?
    }
}

fn valid(addr: SocketAddr) -> bool {
    if addr.port() == 0 {
        return false;
    }
    match addr {
        SocketAddr::V4(v) => {
            let first = v.ip().octets()[0];
            first != 0 && first < 224 && !v.ip().is_link_local()
        }
        SocketAddr::V6(v) => {
            v.scope_id() == 0
                && !v.ip().is_unspecified()
                && !v.ip().is_multicast()
                && !v.ip().is_unicast_link_local()
                && v.ip().to_ipv4_mapped().is_none()
        }
    }
}

// 即便应用策略宽松，公网节点也不能借助本机拨入私网或取得私网连接列表。
fn reachable(from: SocketAddr, endpoint: SocketAddr) -> bool {
    use std::net::IpAddr;
    let local = |ip: IpAddr| match ip.to_canonical() {
        IpAddr::V4(v) => {
            v.is_private() || (v.octets()[0] == 100 && (64..128).contains(&v.octets()[1]))
        }
        IpAddr::V6(v) => v.is_unique_local(),
    };
    let src = from.ip().to_canonical();
    let ip = endpoint.ip().to_canonical();
    valid(endpoint)
        && (!ip.is_loopback() || src.is_loopback())
        && (!local(ip) || local(src) || src.is_loopback())
}
