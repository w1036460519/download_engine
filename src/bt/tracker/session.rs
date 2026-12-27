//! 公开任务按站点独立调度。私有任务只授权当前站点，失败后再切换。
use super::*;
use crate::{
    Direction, Download, Scope, Snapshot,
    backoff::TRACKER,
    bt::{
        bt_log,
        discovery::{Grant, Source},
    },
};
use futures_util::{StreamExt, future::BoxFuture, stream::FuturesUnordered};
use std::{
    collections::{BTreeSet, HashSet},
    sync::{Arc, Mutex},
};
use tokio::time::{sleep_until, timeout_at};
use url::Url;

/// 一个站点在当前寻址版本下的通告状态。Hybrid 的两个版本各自计时。
struct Site {
    /// 可能包含访问参数，诊断日志只输出站点编号。
    url: Arc<Url>,
    /// 与管理层共享该站点的状态和套接字计数，换网后仍保留累计量。
    sample: Arc<Mutex<health::Sample>>,
    /// 常规通告最早时间，成功取服务端间隔，失败取本站退避期限。单次网络超时另行控制。
    next: Instant,
    /// 服务端签发的 tracker id，只回送给原站点，换网后清除。
    id: Option<Vec<u8>>,
    /// 本站已确认开始通告，收尾时才需要向它发送 stopped。
    started: bool,
    /// 本轮不再需要发送 completed，包括启动时已经拥有整份资源的情况。
    completed: bool,
    /// 已获网络许可的事件。请求结束或取消前，重建队列必须跳过此站。
    pending: Option<Event>,
    /// 当前会话禁止调度该地址，区别于有截止时间的失败退避。
    disabled: bool,
}

/// 由任务快照推导通告行为。停止定期通告和结束分享可以独立发生。
#[derive(Clone, Copy, PartialEq, Eq, Default)]
struct Mode {
    /// 整份种子已完成。仅完成所选文件时可能仍为 false。
    complete: bool,
    /// 不再发常规通告。已启动站点仍需处理完成和停止事件。
    silent: bool,
    /// 分享已结束。收尾后可关闭会话并撤销候选授权。
    finished: bool,
}

/// 一次异步通告返回的快照，由会话串行处理，避免多个网络请求同时修改调度表。
struct Outcome {
    /// sites 的零基下标，对外展示时加一。
    index: usize,
    /// 发出时选定的事件，结算时不能用最新任务状态重新推断。
    event: Event,
    /// 发出请求时的剩余字节数。响应回来时任务可能已经完成。
    left: u64,
    /// 本次请求执行耗时，包括解析和各地址尝试，不含等待站点到期的时间。
    elapsed: Duration,
    /// 本次网络许可允许保留的候选数量上限。
    limit: usize,
    /// 协议解析结果，尚未执行会话级候选筛选。
    reply: Result<Response>,
}

/// 按完成顺序交付单站结果，慢站点不会阻塞已就绪的回复。
type Flights = FuturesUnordered<BoxFuture<'static, Outcome>>;

/// 单个任务、单个寻址版本的通告调度器。由调用方循环调用 next 推进。
/// 每个站点最多有一个在途请求。网络层统一限制同一任务的并发，两个版本共享额度。
pub struct Session {
    /// 防止同一任务重复注册通告会话。私有任务跨版本互斥。
    registration: Registration,
    /// 向发现模块提供的有界候选快照，候选仍受来源授权和有效期约束。
    pub(in crate::bt) candidates: Vec<Peer>,
    /// 为各站点提供一致的本机身份、访问策略和 TLS 配置。
    client: Client,
    /// 当前任务绑定，磁链获取元数据后可切换为文件任务。
    owner: Owner,
    /// 本会话的寻址版本，同时用于区分统计和候选来源。
    swarm: Swarm,
    /// 当前寻址版本的 20 字节通告值，v2 使用完整哈希的前 20 字节。
    hash: [u8; 20],
    /// 客户端生成的会话标识，各站共用。与服务端返回的 Site.id 分开维护。
    key: u32,
    /// 网络代号。换网后不得接纳旧请求的结果。
    epoch: u64,
    /// 签发给这一轮候选的授权令牌，撤销时使相关授权一起失效。
    grant: CancellationToken,
    /// 会话已结束时拒绝继续推进，避免再次发出通告。
    closed: bool,
    /// 同一任务各寻址版本共享的地址、策略及统计。
    plan: Arc<Plan>,
    /// 接收管理层已保存的配置变化，包括追加地址和完成后通告开关。
    options: tokio::sync::watch::Receiver<health::Options>,
    /// 下标在会话内保持稳定，排序只改变队列中的索引。
    sites: Vec<Site>,
    /// 仅私有任务使用种子内的访问顺序，同层打乱。公开任务没有单站限制。
    private_order: Vec<usize>,
    /// 私有任务当前成功的站点，失败后才重新选站。
    active: Option<usize>,
    /// 按单调时钟的到期时间排序，站点下标用于区分同时到期的请求。
    queue: BTreeSet<(Instant, usize)>,
    /// 等待任意一站完成即可补位。仅通过可变借用推进，不在网络等待期间持锁。
    flights: Mutex<Flights>,
    /// 最近一次根据任务快照计算的通告模式。
    mode: Mode,
}

impl Drop for Session {
    /// 同步释放在途请求、候选授权和注册键。销毁时不会主动发送 stopped。
    fn drop(&mut self) {
        self.cancel_pending();
        self.revoke();
        self.owner.handle().bt.trackers.remove(self.registration);
    }
}

impl Session {
    /// 选择通告哈希并登记会话。保留种子的分层规则，公开磁链的地址可并行调度。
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
            Swarm::V2 => v2.map(|h| h[..20].try_into().unwrap()),
        }
        .ok_or(Failure::Unsupported)?;
        let registration = (owner.id(), (!owner.private()).then_some(swarm));
        let registry = &owner.handle().bt.trackers;
        let managed = registry.get(owner.id());
        let plan = managed
            .clone()
            .unwrap_or_else(|| Plan::unmanaged(owner.private()));
        let mut order = Vec::new();
        let mut urls = Vec::new();
        for group in tiers {
            let start = urls.len();
            urls.extend(group.into_iter().map(Arc::new));
            if !owner.private() {
                continue;
            }
            order.extend(start..urls.len());
            for i in (start + 1..urls.len()).rev() {
                order.swap(i, start + random()? as usize % (i + 1 - start));
            }
        }
        let options = plan.options.subscribe();
        if managed.is_some() {
            urls = options.borrow().urls();
        }
        // 托管的公开任务允许空列表，后续可通过配置更新唤醒会话。
        if !(urls.is_empty() && managed.is_some() && !owner.private())
            && !urls
                .iter()
                .any(|u| wire::valid(u) && (client.settings.tracker)(u, None))
        {
            return Err(Failure::Untrusted);
        }
        let key = random()?;
        let (epoch, grant) = owner.handle().network().bt_grant();
        registry.register(registration, epoch, plan.clone())?;
        let mut session = Self {
            registration,
            candidates: vec![],
            client,
            owner,
            swarm,
            hash,
            key,
            epoch,
            grant,
            closed: false,
            plan,
            options,
            sites: vec![],
            private_order: order,
            active: None,
            queue: Default::default(),
            flights: Default::default(),
            mode: Mode::default(),
        };
        session.extend(urls);
        Ok(session)
    }

    /// 只追加尚未加载的地址，重复通知不会重置原站点的退避和会话标识。
    /// 恢复时将 Unix 时间换算为剩余等待时长，运行期间使用单调时钟。
    fn extend(&mut self, urls: Vec<Arc<Url>>) {
        let now = Instant::now();
        let timestamp = health::wall_ms();
        for url in urls.into_iter().skip(self.sites.len()) {
            let i = self.sites.len();
            let sample = self.plan.sample(self.swarm, i + 1);
            let disabled = !wire::valid(&url) || !(self.client.settings.tracker)(&url, None);
            let next = {
                let mut s = sample.lock().unwrap();
                if disabled {
                    s.status.state = Reachability::Blocked;
                }
                let ms = s
                    .status
                    .next_at_ms
                    .unwrap_or_default()
                    .saturating_sub(timestamp);
                now + Duration::from_millis(ms.min(604800000))
            };
            self.sites.push(Site {
                url,
                sample,
                next,
                id: None,
                started: false,
                completed: false,
                pending: None,
                disabled,
            });
        }
        self.rebuild();
    }

    /// 在配置、网络或生命周期变化后重建队列。已获准的请求不重复入队。
    /// 完成和停止事件可提前发送，常规请求仍遵守各站点的 next。
    fn rebuild(&mut self) {
        self.queue.clear();
        let now = Instant::now();
        let private_site = self.active.or_else(|| {
            self.private_order
                .iter()
                .copied()
                .filter(|&i| !self.sites[i].disabled)
                .min_by_key(|&i| self.sites[i].next)
        });
        for (i, s) in self.sites.iter().enumerate() {
            if s.disabled || s.pending.is_some() || self.owner.private() && Some(i) != private_site
            {
                continue;
            }
            if s.started && (self.mode.silent || self.mode.complete && !s.completed) {
                self.queue.insert((now, i));
            } else if !self.mode.silent {
                self.queue.insert((s.next, i));
            }
        }
    }

    /// 首次通告优先。已启动站点需要同时完成和停止时，先发送 completed。
    fn event(&self, i: usize) -> Event {
        let site = &self.sites[i];
        if !site.started {
            Event::Started
        } else if self.mode.complete && !site.completed {
            Event::Completed
        } else if self.mode.silent {
            Event::Stopped
        } else {
            Event::Regular
        }
    }

    /// 释放在途请求及其网络许可。已发出的 stopped 可能已送达，取消后避免重复发送。
    pub(in crate::bt) fn cancel_pending(&mut self) {
        if self.flights.get_mut().unwrap().is_empty() {
            return;
        }
        self.flights.get_mut().unwrap().clear();
        for site in &mut self.sites {
            if let Some(event) = site.pending.take() {
                if event == Event::Stopped {
                    site.started = false;
                    site.id = None;
                }
                site.sample.lock().unwrap().status.in_flight = false;
            }
        }
        self.plan.changed();
        self.rebuild();
    }

    /// 网络换代时撤销旧候选，重新生成会话标识并清除旧站点的重询限制。
    fn reset(&mut self) -> Result<()> {
        self.cancel_pending();
        self.revoke();
        (self.epoch, self.grant) = self.owner.handle().network().bt_grant();
        self.owner
            .handle()
            .bt
            .trackers
            .reset(self.registration, self.epoch);
        self.key = random()?;
        self.candidates.clear();
        self.active = None;
        for site in &mut self.sites {
            site.started = false;
            site.completed = false;
            site.id = None;
            site.next = Instant::now();
            let mut stats = site.sample.lock().unwrap();
            let s = &mut stats.status;
            s.next_at_ms = None;
            s.consecutive_failures = 0;
            if !site.disabled {
                s.state = Reachability::Unchecked;
                s.peers = 0;
                s.elapsed_ms = None;
            }
        }
        self.rebuild();
        Ok(())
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
        self.cancel_pending();
        self.owner
            .bind(&mut self.candidates, metadata, entries)
            .await
    }

    /// 把磁链会话绑定到文件任务，保留通告标识和重询期限，避免重复发送 started。
    pub(in crate::bt) fn promote(&mut self, task: &Task) {
        self.cancel_pending();
        self.owner.promote(task, &mut self.candidates);
    }

    /// 撤销本轮候选授权。私有资源切换站点时还需断开旧来源的连接。
    fn revoke(&self) {
        self.grant.cancel();
        if self.owner.private() {
            self.owner
                .handle()
                .network()
                .retire_private(self.owner.id());
        }
    }

    /// 返回整份资源的剩余字节数。元数据未知时用非零占位值避免误报做种。
    fn left(&self) -> u64 {
        match &self.owner {
            Owner::Task(t) => t.left(),
            Owner::Magnet(_) => 1,
        }
    }

    /// 从任务正文计数生成请求快照。Tracker 自身的协议流量不计入分享量。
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

    fn wait_for_capacity(&self, now: Instant) -> Instant {
        let retry = self
            .owner
            .handle()
            .network()
            .dial_retry()
            .unwrap_or_else(|| now + Duration::from_millis(200));
        self.owner
            .handle()
            .network()
            .bt_dial_room(self.owner.id(), self.epoch, 0);
        // Peer 可同步补位，Tracker 则要等下一次重试。仅为受阻通告短暂让位。
        self.plan.peers.lock().unwrap().tracker_retry_until =
            Some(retry + Duration::from_millis(250));
        retry
    }

    /// 按到期顺序向网络层申请许可，成功后才将站点从队列移到在途集合。
    /// 返回下一次唤醒时间。额度不足时保留队首，等待重试，不能给站点记一次失败。
    async fn start_due(&mut self) -> Result<Option<Instant>> {
        let limit = self.plan.tracker_limit();
        while let Some(&(at, i)) = self.queue.first() {
            if at > Instant::now() {
                return Ok(Some(at));
            }
            let h = self.owner.handle();
            // 等待本会话的在途结果或额度变化，避免为已满的队列重复申请许可。
            if self.flights.get_mut().unwrap().len() >= usize::from(limit) {
                return Ok(None);
            }
            let lease = match h.discover(self.owner.id(), self.owner.phase(), limit).await {
                Ok(l) => l,
                Err(NetworkError::Capacity) => {
                    return Ok(Some(self.wait_for_capacity(Instant::now())));
                }
                Err(e) => return Err(e.into()),
            };
            if lease.epoch != self.epoch || self.grant.is_cancelled() {
                return Err(Failure::Cancelled);
            }
            self.queue.pop_first();
            let event = self.event(i);
            let message = self.message(event);
            let site = &mut self.sites[i];
            let first = {
                let mut sample = site.sample.lock().unwrap();
                sample.status.in_flight = true;
                sample.status.requests == 0
            };
            // 公开任务还有站点排队时，首次通告给整个站点一个超时窗口。
            // 防止一个多 IP 的慢站连续占用名额；后续重试仍可逐地址尝试。
            let bounded = first
                && !self.owner.private()
                && self
                    .queue
                    .first()
                    .is_some_and(|(at, _)| *at <= Instant::now());
            let request = scheduler::Request {
                task: self.owner.id(),
                index: i + 1,
                url: site.url.clone(),
                id: site.id.clone(),
                sample: Arc::clone(&site.sample),
                client: self.client.clone(),
                handle: h.clone(),
            };
            site.pending = Some(event);
            let limit = lease.limits.sources;
            self.flights.get_mut().unwrap().push(Box::pin(async move {
                let begin = Instant::now();
                let left = message.left;
                let timeout = lease.limits.attempt_timeout;
                let exchange = request.run(lease, message);
                let reply = if bounded {
                    timeout_at(begin + timeout, exchange)
                        .await
                        .unwrap_or(Err(Failure::Timeout))
                } else {
                    exchange.await
                };
                Outcome {
                    index: i,
                    event,
                    left,
                    limit,
                    elapsed: begin.elapsed(),
                    reply,
                }
            }));
        }
        Ok(None)
    }

    /// 分别检查所选文件和整份种子的完成情况。关闭完成后通告不改变 Peer 分享策略。
    fn update_mode(&mut self, t: &Snapshot) {
        let finished = t.sharing_finished();
        let done = t.download == Download::Completed;
        let mode = Mode {
            complete: done && self.left() == 0,
            silent: finished || done && !self.options.borrow().announce,
            finished,
        };
        if self.mode != mode {
            self.mode = mode;
            self.rebuild();
        }
    }

    /// 一个结果即可唤醒 Peer 调度；其余已获准请求在下一次轮询中继续。
    pub async fn next(&mut self, deadline: Instant) -> Result<Report> {
        if self.closed {
            return Err(Failure::Closed);
        }
        /// 保护本次等待。第二个字段仅在成功返回报告时为真，允许下次继续轮询其余请求。
        struct Guard<'a>(&'a mut Session, bool);
        impl Drop for Guard<'_> {
            /// 超时、出错或调用方丢弃等待中的 Future 时释放在途许可。
            fn drop(&mut self) {
                if !self.1 {
                    self.0.cancel_pending();
                }
            }
        }
        let mut guard = Guard(self, false);
        let r = timeout_at(deadline, guard.0.wait())
            .await
            .unwrap_or(Err(Failure::Timeout));
        guard.1 = r.is_ok();
        r
    }

    /// 等待请求结果、最近到期时间或网络状态变化。暂停时不保留在途请求。
    async fn wait(&mut self) -> Result<Report> {
        let net = self.owner.handle().network().clone();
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
            if view.paused_or_deleting() {
                self.cancel_pending();
                changes.changed().await.map_err(|_| Failure::Closed)?;
                continue;
            }
            if self.grant.is_cancelled() || self.epoch != net.epoch() {
                self.reset()?;
            }
            if self.options.has_changed().unwrap_or(false) {
                let urls = self.options.borrow_and_update().urls();
                self.extend(urls);
            }
            self.update_mode(&task);
            let wake = match self.start_due().await {
                Ok(at) => at,
                Err(Failure::Cancelled | Failure::Kernel(crate::Error::Paused)) => continue,
                Err(e) => return Err(e),
            };
            let flights = self.flights.get_mut().unwrap();
            if flights.is_empty() && self.queue.is_empty() && self.mode.finished {
                self.closed = true;
                self.revoke();
                return Err(Failure::Closed);
            }
            let outcome = tokio::select! {
                Some(r)=flights.next(),if !flights.is_empty()=>r,
                _=async{if let Some(at)=wake{sleep_until(at).await}},if wake.is_some()=>continue,
                r=changes.changed()=>{r.map_err(|_|Failure::Closed)?;continue;}
            };
            if net.epoch() != self.epoch || self.grant.is_cancelled() {
                self.reset()?;
                continue;
            }
            match self.finish(outcome) {
                Ok(Some(report)) => return Ok(report),
                Ok(None) => continue,
                Err(e) => return Err(e),
            }
        }
    }

    /// 结算单站请求，更新统计、重询时间和候选授权。
    /// 返回 Some 时上层可立即消费本次候选，None 表示继续等待其他请求或重试。
    fn finish(&mut self, r: Outcome) -> Result<Option<Report>> {
        let now = Instant::now();
        let i = r.index;
        let site = &mut self.sites[i];
        site.pending = None;
        let mut sample = site.sample.lock().unwrap();
        let stats = &mut sample.status;
        stats.in_flight = false;
        self.plan.changed();
        let mut state = Reachability::Available;
        let mut peers = vec![];
        let mut failure = None;
        let (reply, retry) = match r.reply {
            Ok(Response::Accepted(reply)) => (Ok(reply), None),
            Ok(Response::Rejected(retry)) => (Err(Failure::Rejected), Some(retry)),
            Err(error) => (Err(error), None),
        };
        match reply {
            Err(
                Failure::Network(NetworkError::Capacity)
                | Failure::Busy
                | Failure::Cancelled
                | Failure::Kernel(crate::Error::Paused),
            ) => {
                drop(sample);
                // 本地额度不足或操作被取消，不代表远端不可用。短暂让出调度机会。
                let retry = if matches!(reply, Err(Failure::Network(NetworkError::Capacity))) {
                    self.wait_for_capacity(now)
                } else {
                    now + Duration::from_millis(200)
                };
                self.queue.insert((retry, i));
                return Ok(None);
            }
            Err(e @ (Failure::Network(_) | Failure::Kernel(_) | Failure::Random)) => {
                drop(sample);
                self.rebuild();
                return Err(e);
            }
            Err(e) => {
                state = Reachability::failure(e).unwrap_or(Reachability::Unreachable);
                stats.failures += 1;
                stats.timeouts += u64::from(e == Failure::Timeout);
                // 失败只更新重试要求，保留最近一次成功通告的间隔和站点人数。
                stats.retry_interval = retry.and_then(Retry::seconds);
                let fallback = TRACKER.failed(&mut stats.consecutive_failures);
                site.next = now + retry.and_then(Retry::delay).unwrap_or(fallback);
                if state == Reachability::Blocked || retry == Some(Retry::Never) {
                    site.disabled = true;
                }
                failure = Some(e);
            }
            Ok(reply) => {
                stats.successes += 1;
                stats.consecutive_failures = 0;
                stats.retry_interval = None;
                stats.peers_received += reply.peers.len() as u64;
                if r.event != Event::Stopped {
                    stats.interval = Some(reply.interval);
                    stats.min_interval = reply.min_interval;
                    stats.seeders = reply.seeders;
                    stats.leechers = reply.leechers;
                    site.next = now + reply.delay();
                    site.started = true;
                    site.completed |=
                        r.left == 0 && matches!(r.event, Event::Started | Event::Completed);
                    if reply.id.is_some() {
                        site.id = reply.id;
                    }
                    let settings = &self.client.settings;
                    let empty = reply.peers.is_empty();
                    for (address, remote) in reply.peers {
                        if peers.len() >= r.limit {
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
                                invitation: None,
                                source: Source::Tracker(self.swarm),
                                referral: None,
                                remote,
                                until: Some(site.next),
                                session: self.grant.clone(),
                                allow: settings.peer.clone(),
                            },
                        ));
                    }
                    stats.peers_accepted += peers.len() as u64;
                    if peers.is_empty() {
                        state = if empty {
                            Reachability::Empty
                        } else {
                            Reachability::Filtered
                        };
                    }
                }
            }
        }
        // 完成事件一旦结算就不再重复发送，远端失败也会走到这里。
        if r.event == Event::Completed {
            site.completed = true;
        }
        // 停止事件结算后丢弃旧身份。失败时保留退避期限，成功则允许立即重新启动。
        if r.event == Event::Stopped {
            site.started = false;
            site.completed = false;
            site.id = None;
            // 已确认 stopped 结束本次会话。重新启用时发送新的 started。
            if failure.is_none() {
                site.next = now;
            }
        }
        let report_result =
            stats.requests == 0 || stats.state != state || stats.peers != peers.len();
        stats.requests += 1;
        stats.next_at_ms = (retry != Some(Retry::Never)).then(|| {
            health::wall_ms()
                .saturating_add(site.next.saturating_duration_since(now).as_millis() as u64)
        });
        stats.elapsed_ms = Some(r.elapsed.as_millis() as u64);
        if r.event != Event::Stopped || failure.is_some() {
            stats.state = state;
            stats.peers = peers.len();
        }
        bt_log!(
            "tracker.result task={} index={} state={state:?} elapsed_ms={} peers={}",
            self.owner.id().1,
            i + 1,
            r.elapsed.as_millis(),
            peers.len()
        );
        drop(sample);
        // 只保留站点编号，避免 Tracker 地址里的访问令牌进入宿主日志。
        if r.event != Event::Stopped && report_result {
            crate::diagnostics::bt(
                self.owner.id(),
                "tracker",
                failure.is_some(),
                format_args!(
                    "tracker={} state={state:?} peers={} elapsed_ms={}",
                    i + 1,
                    peers.len(),
                    r.elapsed.as_millis()
                ),
            );
        }
        if self.owner.private() {
            if failure.is_none() {
                self.active = Some(i);
            } else if self.active == Some(i) && r.event != Event::Stopped {
                self.active = None;
                self.revoke();
                self.grant = self.owner.handle().network().bt_grant().1;
                self.sites[i].id = None;
                self.sites[i].started = false;
                self.candidates.clear();
            }
        }
        if self.private_order.is_empty()
            && !self.mode.silent
            && (!self.mode.complete || self.sites[i].completed)
        {
            if !self.sites[i].disabled {
                self.queue.insert((self.sites[i].next, i));
            }
        } else {
            self.rebuild();
        }
        let more = !self.flights.get_mut().unwrap().is_empty()
            || self.queue.first().is_some_and(|(at, _)| *at <= now);
        if let Some(e) = failure {
            // 本地拨号限额只推迟队列时间。还有已到期的站点没拿到名额时，本轮尚未结束。
            if more
                || self.mode.silent
                || self.queue.iter().any(|&(_, j)| self.sites[j].next <= now)
            {
                return Ok(None);
            }
            return Err(e);
        }
        if r.event != Event::Stopped {
            // 独立保留尚未到期的其他站点候选。合并上限只取全局来源预算。
            let mut seen: HashSet<_> = peers.iter().map(Peer::address).collect();
            let mut combined = peers.clone();
            combined.extend(
                self.candidates
                    .drain(..)
                    .filter(|p| p.current() && seen.insert(p.address()))
                    .take(r.limit.saturating_sub(peers.len())),
            );
            self.candidates = combined;
        }
        if self.mode.finished && self.queue.is_empty() && self.flights.get_mut().unwrap().is_empty()
        {
            self.closed = true;
            self.revoke();
        }
        let next = if self.closed {
            None
        } else if more {
            Some(now)
        } else {
            Some(
                self.queue
                    .first()
                    .map(|k| k.0)
                    .unwrap_or(self.sites[i].next),
            )
        };
        Ok(Some(Report {
            event: r.event,
            peers,
            next,
        }))
    }

    /// 在同一个截止时间内尽力通知已启动的站点。超时后释放本地资源，不保证远端收到。
    pub async fn stop(&mut self, deadline: Instant) -> Result<()> {
        if self.closed {
            return Ok(());
        }
        self.cancel_pending();
        self.mode = Mode {
            silent: true,
            finished: true,
            complete: false,
        };
        self.rebuild();
        let result = timeout_at(deadline, async {
            while !self.grant.is_cancelled() {
                let wake = self.start_due().await?;
                if self.flights.get_mut().unwrap().is_empty() {
                    if let Some(at) = wake {
                        sleep_until(at).await;
                        continue;
                    }
                    break;
                }
                let r = self.flights.get_mut().unwrap().next().await.unwrap();
                self.finish(r)?;
            }
            Ok(())
        })
        .await
        .unwrap_or(Err(Failure::Timeout));
        self.cancel_pending();
        self.revoke();
        self.closed = true;
        result
    }
}
