//! BEP 12 与 BEP 27。按任务串行通告，定时等待不占连接。暂停恢复时重新计算是否到期。
use super::*;
use crate::bt::bt_log;
use crate::bt::discovery::{Grant, Source};
use crate::{Direction, Download, Scope, Snapshot, network::Discovery};
use std::collections::HashSet;
use tokio::{
    net::lookup_host,
    time::{sleep_until, timeout_at},
};
use url::{Host, Url};

const NO_PROGRESS: Duration = Duration::from_secs(60);

struct Site {
    index: usize,           // 在原始去重列表中的稳定编号
    failures: u8,           // 仅统计已确认的站点失败
    url: Url,               // 不可记录到日志
    id: Option<Vec<u8>>,    // 仅属于当前 URL
    retry: Option<Instant>, // 失败退避或磁链站点给出的最早重询时间
    started: bool,          // 已接收本轮开始事件
    completed: bool,        // 本轮无需再发完成事件
}

/// 公开任务的每个寻址版本各有一个活动会话，私有任务只允许一个活动会话。持续调用 next 驱动重询，退出前用 stop 主动结束。
/// 丢弃会撤销候选和相关连接，不启动隐式网络请求。
pub struct Session {
    registration: Registration,              // 引擎内的唯一通告权
    pub(in crate::bt) candidates: Vec<Peer>, // 单来源磁力过渡和联合发现共用同一轮候选
    client: Client,                          // 访问策略及本地身份
    owner: Owner,                            // 实例号固定，不随删除后重加而变更
    swarm: Swarm,                            // 同一次会话使用同一寻址版本
    hash: [u8; 20],                          // 20 字节的寻址值
    key: u32,                                // BEP 7 会话标识
    groups: Vec<Vec<Site>>,                  // 同层随机排序，最近一次成功的站点移至层首
    active: Option<usize>,                   // 当前成功站点在该层首位
    magnet_hints: bool,                      // 仅公开磁链允许跨站补源，绑定后保留
    supplement: Option<Instant>,             // 首字节迟迟未到时尝试其他站点
    next: Instant,                           // 重询时限或失败后的退避期限
    epoch: u64,                              // 上一次成功时的网络版本
    failures: u32,                           // 连续整轮失败次数
    grant: CancellationToken,                // 授权结束时立即撤销相关对端
    stop_pending: bool,                      // 已准入的停止请求尚未得到结果
    closed: bool,                            // 停止后不再接受重询
}

impl Drop for Session {
    fn drop(&mut self) {
        self.revoke();
        self.owner.handle().bt.trackers.remove(self.registration);
    }
}

impl Session {
    pub(super) fn new(
        client: Client,
        owner: Owner,
        swarm: Swarm,
        v1: Option<[u8; 20]>,
        v2: Option<[u8; 32]>,
        tiers: Vec<Vec<Url>>,
    ) -> Result<Self> {
        let hash = match swarm {
            Swarm::V1 => v1,
            Swarm::V2 => v2.map(|h| {
                let mut short = [0; 20];
                short.copy_from_slice(&h[..20]);
                short
            }),
        }
        .ok_or(Failure::Unsupported)?;
        let mut groups = Vec::new();
        let mut statuses = Vec::new();
        for tier in tiers {
            let mut group: Vec<_> = tier
                .into_iter()
                .filter_map(|url| {
                    let index = statuses.len() + 1;
                    let allowed = wire::valid(&url) && (client.settings.tracker)(&url, None);
                    statuses.push(TrackerStatus {
                        index,
                        swarm,
                        state: if allowed {
                            Reachability::Unchecked
                        } else {
                            Reachability::Blocked
                        },
                        peers: 0,
                        elapsed_ms: None,
                    });
                    allowed.then_some(Site {
                        index,
                        failures: 0,
                        url,
                        id: None,
                        retry: None,
                        started: false,
                        completed: false,
                    })
                })
                .collect();
            if group.is_empty() {
                continue;
            }
            for i in (1..group.len()).rev() {
                group.swap(i, random()? as usize % (i + 1));
            }
            groups.push(group);
        }
        bt_log!(
            "tracker.session task={} swarm={swarm:?} tiers={}",
            owner.id().1,
            groups.len()
        );
        if groups.is_empty() {
            return Err(Failure::Untrusted);
        }
        let key = random()?;
        let (epoch, grant) = owner.handle().network().bt_grant();
        let registration = (owner.id(), (!owner.private()).then_some(swarm));
        owner
            .handle()
            .bt
            .trackers
            .register(registration, epoch, statuses)?;
        Ok(Self {
            registration,
            candidates: Vec::new(),
            magnet_hints: matches!(owner, Owner::Magnet(_)) && groups.len() > 1,
            supplement: None,
            client,
            owner,
            swarm,
            hash,
            key,
            groups,
            active: None,
            next: Instant::now(),
            epoch,
            failures: 0,
            grant,
            stop_pending: false,
            closed: false,
        })
    }

    /// 将当前公开磁力会话直接过渡到正文下载，保留重询时间、身份和授权。
    /// 接收校验通过的元数据及同序文件授权，返回原任务和仍有效的候选。失败时不发布新候选。
    pub async fn bind(
        &mut self,
        metadata: Metadata,
        entries: Vec<crate::storage::Entry>,
    ) -> super::super::Result<(Task, Vec<Peer>)> {
        if self.closed {
            return Err(BtError::Cancelled);
        }
        self.owner
            .bind(&mut self.candidates, metadata, entries)
            .await
    }

    // 保持通告标识、当前站点和重询期限，绑定后不重复发送 started。
    pub(in crate::bt) fn promote(&mut self, task: &Task) {
        self.owner.promote(task, &mut self.candidates);
        if self.supplement.is_some() && !self.candidates.is_empty() {
            self.supplement = Some(Instant::now() + NO_PROGRESS);
        }
    }

    fn revoke(&self) {
        self.grant.cancel();
        if self.owner.private() {
            self.owner
                .handle()
                .network()
                .retire_private(self.owner.id());
        }
    }

    fn left(&self) -> u64 {
        // 磁力元数据未知时使用非零占位值，不能把自己发布成完整种子。
        match &self.owner {
            Owner::Task(t) => t.left(),
            Owner::Magnet(_) => 1,
        }
    }

    fn message(&self, event: Event) -> Announce {
        let bandwidth = self.owner.handle().bandwidth();
        let bytes = |dir| {
            bandwidth
                .usage(Scope::Task(self.owner.id(), dir))
                .transferred
                .min(u64::MAX as u128) as u64
        };
        Announce {
            event,
            hash: self.hash,
            peer_id: self.client.settings.peer_id,
            port: self.client.settings.port.get(),
            key: self.key,
            left: self.left(),
            down: bytes(Direction::Download),
            up: bytes(Direction::Upload),
        }
    }

    fn event(&self, task: &Snapshot) -> Option<Event> {
        let finished = task.download == Download::Completed;
        let stopping = task.sharing_finished();
        let Some(i) = self.active else {
            return (!stopping).then_some(Event::Started);
        };
        if finished && self.left() == 0 && !self.groups[i][0].completed {
            return Some(Event::Completed);
        }
        Some(if stopping {
            Event::Stopped
        } else {
            Event::Regular
        })
    }

    /// 等待至重询到期或任务完成，尝试一次分组通告。deadline 包括暂停和退避时间。
    /// 返回成功报告，整轮失败后保留退避。调用方超时可用新截止时间继续，暂停和删除不发请求。
    pub async fn next(&mut self, deadline: Instant) -> Result<Report> {
        if self.closed {
            return Err(Failure::Closed);
        }
        timeout_at(deadline, self.wait())
            .await
            .map_err(|_| Failure::Timeout)?
    }

    async fn wait(&mut self) -> Result<Report> {
        let net = self.owner.handle().network();
        let mut changes = net.changes();
        loop {
            changes.borrow_and_update();
            let view = self.owner.handle().snapshot(self.owner.id()).await?;
            let task = view.task;
            if task.deleting {
                return Err(crate::Error::Deleting.into());
            }
            if task.selected_size.is_none() != (self.owner.phase() == SourcePhase::Magnet) {
                return Err(Failure::Closed);
            }
            if task.paused || view.global_paused || view.protocol_paused {
                changes.changed().await.map_err(|_| Failure::Closed)?;
                continue;
            }
            if self.grant.is_cancelled() || self.epoch != net.epoch() {
                // 换网或重新启用 P2P 后需重新通告，不能重放上一轮的站点标识。
                let key = random()?;
                self.revoke();
                (self.epoch, self.grant) = net.bt_grant();
                self.owner
                    .handle()
                    .bt
                    .trackers
                    .reset(self.registration, self.epoch);
                self.key = key;
                self.candidates.clear();
                self.next = Instant::now();
                self.supplement = None;
                self.failures = 0;
                self.stop_pending = false;
                if let Some(i) = self.active.take()
                    && self.owner.private()
                {
                    self.groups.swap(0, i);
                }
                for site in self.groups.iter_mut().flatten() {
                    site.failures = 0;
                    site.id = None;
                    site.retry = None;
                    site.started = false;
                    site.completed = false;
                }
            }
            let event = self.event(&task).ok_or(Failure::Closed)?;
            if task.written > 0 || task.verified > 0 {
                self.magnet_hints = false;
                self.supplement = None;
            }
            let due = self.due();
            if due > Instant::now() && (event == Event::Regular || self.failures != 0) {
                tokio::select! {
                    _=sleep_until(due)=>{},
                    result=changes.changed()=>{result.map_err(|_|Failure::Closed)?;}
                }
                continue;
            }
            match self.round(event).await {
                Err(Failure::Network(NetworkError::Capacity) | Failure::Busy) => {
                    // 同一批恢复只占用空闲的发现和拨号预算，不给站点记失败。
                    let at = net
                        .dial_retry()
                        .unwrap_or_else(|| Instant::now() + Duration::from_millis(200));
                    sleep_until(at).await;
                }
                Err(Failure::Kernel(crate::Error::Paused) | Failure::Cancelled) => continue,
                result => return result,
            }
        }
    }

    fn due(&self) -> Instant {
        self.supplement.map_or(self.next, |at| at.min(self.next))
    }

    /// 仅向当前已启动的站点发停止事件。暂停、失效或超时均结束本地授权，不触发故障切换。
    pub async fn stop(&mut self, deadline: Instant) -> Result<()> {
        if self.closed {
            return Ok(());
        }
        // 退出会丢弃 next 的等待。停止事件可能已送达，不能因尚未读取回复再发一轮。
        let result = if self.active.is_some() && !self.grant.is_cancelled() && !self.stop_pending {
            timeout_at(deadline, self.round(Event::Stopped))
                .await
                .unwrap_or(Err(Failure::Timeout))
                .map(|_| ())
        } else {
            Ok(())
        };
        self.revoke();
        self.closed = true;
        result
    }

    async fn round(&mut self, event: Event) -> Result<Report> {
        let discovery = self
            .owner
            .handle()
            .discover(self.owner.id(), self.owner.phase())
            .await?;
        if self.grant.is_cancelled() || self.epoch != discovery.epoch {
            return Err(Failure::Cancelled);
        }
        let mut last = Failure::Untrusted;
        let mut order: Vec<_> = (0..self.groups.len()).collect();
        if let Some(i) = self.active
            && (self.owner.private() || event != Event::Regular)
        {
            order.remove(i);
            order.insert(0, i);
        } else if let Some(i) = self.active
            && self.supplement.is_some()
        {
            // 空回复或候选一直无法提供内容时，从下一个提示开始。
            order.rotate_left(i + 1);
        }
        for i in order {
            for j in 0..self.groups[i].len() {
                let current = self.active == Some(i) && j == 0;
                if event == Event::Stopped && !current {
                    continue;
                }
                let site = &self.groups[i][j];
                if (!current || event == Event::Regular)
                    && site.retry.is_some_and(|t| t > Instant::now())
                {
                    continue;
                }
                let send = if !site.started {
                    Event::Started
                } else if current {
                    event
                } else {
                    Event::Regular
                };
                let message = self.message(send);
                let index = site.index;
                let start = Instant::now();
                let result = tokio::select! {
                    biased;
                    _=discovery.cancel.cancelled()=>return Err(Failure::Cancelled),
                    result=self.contact(&discovery,i,j,&message)=>result,
                };
                if discovery.cancel.is_cancelled()
                    || discovery.epoch != self.owner.handle().network().epoch()
                {
                    return Err(Failure::Cancelled);
                }
                let elapsed = start.elapsed();
                match result {
                    Ok(reply) => {
                        let empty = reply.peers.is_empty();
                        let report = self.publish(i, j, message, reply, &discovery);
                        if send != Event::Stopped {
                            let state = if empty {
                                Reachability::Empty
                            } else if report.peers.is_empty() {
                                Reachability::Filtered
                            } else {
                                Reachability::Available
                            };
                            self.record(index, state, report.peers.len(), elapsed);
                        }
                        return Ok(report);
                    }
                    Err(
                        e @ (Failure::Network(_)
                        | Failure::Busy
                        | Failure::Cancelled
                        | Failure::Random),
                    ) => return Err(e),
                    Err(e) => {
                        last = e;
                        if let Some(state) = Reachability::failure(e)
                            && event != Event::Stopped
                        {
                            self.record(index, state, 0, elapsed);
                        }
                        let site = &mut self.groups[i][j];
                        let delay = Duration::from_secs(15 << site.failures.min(6));
                        site.failures = site.failures.saturating_add(1);
                        site.retry = Some(Instant::now() + delay);
                        if current && self.owner.private() && event != Event::Stopped {
                            self.revoke();
                            self.grant = self.owner.handle().network().bt_grant().1;
                            self.active = None;
                            let site = &mut self.groups[i][j];
                            site.started = false;
                            site.completed = false;
                        }
                    }
                }
            }
        }
        self.supplement = None;
        self.next = Instant::now() + Duration::from_secs(15 << self.failures.min(6));
        self.failures = self.failures.saturating_add(1);
        Err(last)
    }

    fn record(&self, index: usize, state: Reachability, peers: usize, elapsed: Duration) {
        self.owner
            .handle()
            .bt
            .trackers
            .update(self.registration, index, state, peers, elapsed);
        bt_log!(
            "tracker.result task={} index={index} state={state:?} elapsed_ms={} peers={peers}",
            self.owner.id().1,
            elapsed.as_millis()
        );
    }

    fn publish(
        &mut self,
        i: usize,
        j: usize,
        message: Announce,
        reply: Reply,
        discovery: &Discovery,
    ) -> Report {
        let send = message.event;
        self.groups[i].swap(0, j);
        let site = &mut self.groups[i][0];
        site.failures = 0;
        site.retry = None;
        site.started = true;
        site.completed |= message.left == 0 && matches!(send, Event::Started | Event::Completed);
        if reply.id.is_some() {
            site.id = reply.id;
        }
        self.active = Some(i);
        self.next = Instant::now() + reply.delay;
        self.failures = 0;
        self.epoch = discovery.epoch;
        let mut peers = Vec::new();
        if send == Event::Stopped {
            self.closed = true;
            self.revoke();
        } else {
            let settings = &self.client.settings;
            for (address, remote) in reply.peers {
                if peers.len() >= discovery.limits.sources {
                    break;
                }
                if remote == Some(settings.peer_id) || !(settings.peer)(address) {
                    continue;
                }
                peers.push(Peer::new(
                    self.owner.clone(),
                    self.swarm,
                    address,
                    self.epoch,
                    settings.peer_id,
                    Grant {
                        source: Source::Tracker(self.swarm),
                        referral: None,
                        remote,
                        until: self.next,
                        session: self.grant.clone(),
                        allow: settings.peer.clone(),
                    },
                ));
            }
        }
        self.supplement = None;
        if !self.closed && self.magnet_hints {
            // 下一站补源不缩短本站重询间隔，也不改变现有候选的授权期限。
            self.groups[i][0].retry = Some(self.next);
            let now = Instant::now();
            let earliest = if peers.is_empty() {
                now
            } else {
                now + NO_PROGRESS
            };
            self.supplement = self
                .groups
                .iter()
                .enumerate()
                .filter(|(index, _)| *index != i)
                .map(|(_, tier)| tier[0].retry.unwrap_or(now).max(earliest))
                .min();
            let mut seen: HashSet<_> = peers.iter().map(Peer::address).collect();
            let mut combined = peers.clone();
            combined.extend(
                self.candidates
                    .drain(..)
                    .filter(|p| p.current() && seen.insert(p.address()))
                    .take(discovery.limits.sources.saturating_sub(peers.len())),
            );
            self.candidates = combined;
        } else {
            self.candidates.clone_from(&peers);
        }
        bt_log!(
            "tracker.accepted task={} tier={} peers={} next_ms={}",
            self.owner.id().1,
            i + 1,
            peers.len(),
            self.due()
                .saturating_duration_since(Instant::now())
                .as_millis()
        );
        Report {
            event: send,
            peers,
            next: (!self.closed).then_some(self.due()),
        }
    }

    async fn contact(
        &mut self,
        lease: &Discovery,
        i: usize,
        j: usize,
        message: &Announce,
    ) -> Result<Reply> {
        let site = &self.groups[i][j];
        let url = &site.url;
        let policy = &self.client.settings.tracker;
        if !policy(url, None) {
            return Err(Failure::Untrusted);
        }
        // 拨号窗口已满时，不要在本地等待期间反复查询 DNS 或把排队记成网络请求。
        let network = self.owner.handle().network();
        if network.usage().dialing >= lease.limits.dialing || network.dial_retry().is_some() {
            return Err(Failure::Network(NetworkError::Capacity));
        }
        let host = match url.host().ok_or(Failure::Untrusted)? {
            Host::Domain(s) => s.to_owned(),
            Host::Ipv4(a) => a.to_string(),
            Host::Ipv6(a) => a.to_string(),
        };
        let port = url.port_or_known_default().ok_or(Failure::Untrusted)?;
        let budget = self.owner.handle().bandwidth();
        let timeout = lease.limits.attempt_timeout;
        let addresses = tokio::time::timeout(timeout, lookup_host((host.as_str(), port)))
            .await
            .map_err(|_| Failure::Timeout)??;
        let mut error = Failure::Untrusted;
        for addr in addresses.take(lease.limits.routes) {
            if !policy(url, Some(addr)) {
                continue;
            }
            lease.dial(addr)?;
            bt_log!(
                "tracker.request task={} index={} tier={} site={} scheme={} event={:?}",
                self.owner.id().1,
                site.index,
                i + 1,
                j + 1,
                url.scheme(),
                message.event
            );
            // 地址和拨号额度均已批准。若调用方在收发期间撤销等待，保留标记供 stop 判断。
            self.stop_pending = message.event == Event::Stopped;
            let exchange = async {
                if url.scheme() == "udp" {
                    return udp::send(url, addr, message, &budget, &lease.cancel).await;
                }
                let target = message.http(url, site.id.as_deref());
                let response = http::control_get(
                    &target,
                    addr,
                    &self.client.tls,
                    budget.clone(),
                    timeout,
                    wire::MAX_BODY,
                )
                .await
                .map_err(|e| match e {
                    http::HttpError::Io(io::ErrorKind::WouldBlock) => Failure::Busy,
                    http::HttpError::Io(kind) => Failure::Io(kind),
                    http::HttpError::Timeout => Failure::Timeout,
                    http::HttpError::Status(_) => Failure::Rejected,
                    _ => Failure::Malformed,
                })?;
                Reply::parse(&response)
            };
            let result = tokio::time::timeout(timeout, exchange)
                .await
                .unwrap_or(Err(Failure::Timeout));
            self.stop_pending = false;
            match result {
                Err(e @ (Failure::Io(_) | Failure::Timeout)) => error = e,
                result => return result,
            }
        }
        Err(error)
    }
}
