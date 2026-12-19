//! 每轮查找重新经过控制器准入。等待下一轮时不保留查询额度，调用方释放会话即撤销候选。
use super::{Core, Failure, Id, Node, Owner, Result, Swarm};
use crate::{
    Download, Share, Snapshot,
    bt::{
        BtError, Metadata, Peer, Task,
        discovery::{Grant, Source},
    },
    controller::SourcePhase,
    network::{Discovery, DiscoveryKind, NetworkError},
    storage::Entry,
};
use std::time::Duration;
use tokio::time::{Instant, sleep_until, timeout_at};
use tokio_util::sync::CancellationToken;

/// 一次迭代查找的结果。空列表表示已获得有效回答但未找到符合策略的 Peer。
pub struct Report {
    pub peers: Vec<Peer>, // 当前网络和任务实例的短期授权
    pub responses: usize, // 直接回答 get_peers 的节点数
    pub announced: usize, // 明确确认本机发布的节点数
    pub next: Instant,    // 下一次正常查找的单调时间
}

/// 为某个公开任务及寻址版本驱动查找。每个版本只允许一个活动会话，丢弃后关闭相关连接。
pub struct Session {
    node: Node,                              // 引擎内的共享端口
    owner: Owner,                            // 控制器实例，绑定文件时保持身份
    swarm: Swarm,                            // v1 或 v2 寻址版本
    target: Id,                              // v2 仅在网络寻址时截短
    grant: CancellationToken,                // 端口或会话关闭后撤销
    next: Instant,                           // 查找或退避期限
    failures: u32,                           // 连续失败轮数
    awaiting_share: bool,                    // 上轮仅查找，首次允许分享后可提前取得新令牌并发布
    pub(in crate::bt) candidates: Vec<Peer>, // 单来源磁力过渡和联合发现共用同一轮候选
}

impl Drop for Session {
    fn drop(&mut self) {
        self.grant.cancel();
        if let Some(core) = self.node.0.core.upgrade() {
            core.sessions
                .lock()
                .unwrap()
                .remove(&(self.owner.id(), self.swarm));
        }
    }
}

fn may_publish(task: &Snapshot) -> bool {
    task.shareable != 0 && matches!(task.share, Share::Available | Share::Serving)
}

impl Session {
    pub(super) fn new(
        node: Node,
        owner: Owner,
        swarm: Swarm,
        v1: Option<Id>,
        v2: Option<[u8; 32]>,
    ) -> Result<Self> {
        let core = node.core()?;
        if !core.net.same(&owner.handle().network()) {
            return Err(Failure::Invalid);
        }
        let target = match swarm {
            Swarm::V1 => v1,
            Swarm::V2 => v2.map(|h| {
                let mut id = [0; 20];
                id.copy_from_slice(&h[..20]);
                id
            }),
        }
        .ok_or(Failure::Unsupported)?;
        if !core.sessions.lock().unwrap().insert((owner.id(), swarm)) {
            return Err(Failure::Busy);
        }
        Ok(Self {
            node,
            owner,
            swarm,
            target,
            grant: core.lease.cancel.child_token(),
            next: Instant::now(),
            failures: 0,
            awaiting_share: false,
            candidates: Vec::new(),
        })
    }

    /// 绑定已验证的公开元数据和同序文件授权，返回原编号任务与仍可用的对端。
    /// 拒绝私有资源和已失效的会话。需要跨重启使用时，请先保存最小种子。
    pub async fn bind(
        &mut self,
        metadata: Metadata,
        entries: Vec<Entry>,
    ) -> crate::bt::Result<(Task, Vec<Peer>)> {
        if self.grant.is_cancelled() {
            return Err(BtError::Cancelled);
        }
        self.owner
            .bind(&mut self.candidates, metadata, entries)
            .await
    }

    // 联合发现已完成一次持久化绑定，其它会话只切换使用同一任务，保留重询时钟。
    pub(in crate::bt) fn promote(&mut self, task: &Task) {
        self.owner.promote(task, &mut self.candidates);
    }

    /// 等待到期，执行一轮有界查找。deadline 覆盖暂停、等待本地资源及网络操作。
    /// 已获准分享的任务才发布监听地址。失败后可继续调用，暂停恢复时重新核对控制意图。
    pub async fn next(&mut self, deadline: Instant) -> Result<Report> {
        if Instant::now() >= deadline {
            return Err(Failure::Timeout);
        }
        let cancel = self.grant.clone();
        tokio::select! {
            biased;
            _=cancel.cancelled()=>Err(Failure::Closed),
            result=timeout_at(deadline,self.wait())=>result.map_err(|_|Failure::Timeout)?,
        }
    }

    async fn wait(&mut self) -> Result<Report> {
        let h = self.owner.handle().clone();
        let id = self.owner.id();
        let net = h.network();
        let mut changed = net.changes();
        loop {
            changed.borrow_and_update();
            let view = h.snapshot(id).await?;
            if view.task.deleting
                || view.task.selected_size.is_none() != (self.owner.phase() == SourcePhase::Magnet)
            {
                return Err(Failure::Closed);
            }
            if view.global_paused || view.protocol_paused || view.task.paused {
                changed.changed().await.map_err(|_| Failure::Closed)?;
                continue;
            }
            if view.task.download == Download::Completed && !may_publish(&view.task) {
                return Err(Failure::Closed);
            }
            let first_share = self.awaiting_share && may_publish(&view.task);
            if self.next > Instant::now() && !first_share {
                tokio::select! {
                    _=sleep_until(self.next)=>{},
                    result=changed.changed()=>{result.map_err(|_|Failure::Closed)?;}
                }
                continue;
            }
            let round = match h
                .discover_with(id, self.owner.phase(), DiscoveryKind::Dht)
                .await
            {
                Ok(lease) => lease,
                Err(NetworkError::Capacity) => {
                    tokio::time::sleep(Duration::from_millis(200)).await;
                    continue;
                }
                Err(NetworkError::Control(crate::Error::Paused)) => continue,
                Err(e) => return Err(e.into()),
            };
            let core = self.node.core()?;
            if round.epoch != core.lease.epoch {
                return Err(Failure::Closed);
            }
            let result = tokio::select! {
                biased;
                _=round.cancel.cancelled()=>Err(Failure::Cancelled),
                result=self.round(&core,&round)=>result,
            };
            drop(round);
            match result {
                Err(Failure::Cancelled) => continue,
                Err(e) => {
                    self.awaiting_share = false;
                    self.next = Instant::now() + Duration::from_secs(15 << self.failures.min(6));
                    self.failures = self.failures.saturating_add(1);
                    return Err(e);
                }
                Ok(report) => return Ok(report),
            }
        }
    }

    async fn round(&mut self, core: &Core, round: &Discovery) -> Result<Report> {
        let mut found = core.lookup(round, self.target).await?;
        let mut announced = 0;
        let share = matches!(self.owner, Owner::Task(_))
            && may_publish(&self.owner.handle().snapshot(self.owner.id()).await?.task);
        if share {
            round.publishing()?;
            let view = self.owner.handle().snapshot(self.owner.id()).await?;
            if may_publish(&view.task)
                && !view.protocol_paused
                && !view.global_paused
                && !view.task.paused
            {
                announced = core.publish(round, self.target, &mut found).await?;
            }
        }
        if round.cancel.is_cancelled() || self.grant.is_cancelled() {
            return Err(Failure::Cancelled);
        }
        self.failures = 0;
        self.awaiting_share = !share;
        self.next = Instant::now()
            + Duration::from_secs(if announced > 0 {
                900
            } else if found.peers.is_empty() {
                60
            } else {
                300
            });
        let peers: Vec<_> = found
            .peers
            .into_iter()
            .map(|addr| {
                Peer::new(
                    self.owner.clone(),
                    self.swarm,
                    addr.into(),
                    round.epoch,
                    core.settings.peer_id,
                    Grant {
                        source: Source::Dht(self.swarm),
                        referral: None,
                        remote: None,
                        until: self.next,
                        session: self.grant.clone(),
                        allow: core.settings.peer.clone(),
                    },
                )
            })
            .collect();
        if matches!(self.owner, Owner::Magnet(_)) {
            self.candidates.clone_from(&peers);
        }
        Ok(Report {
            peers,
            responses: found.responses,
            announced,
            next: self.next,
        })
    }
}
