//! 复用真实通告判定可用性。对外仅发布脱敏状态，恢复快照由任务管理器保存。
use super::{Client, Failure, MAX_TRACKERS, Registration, Swarm, TrackerAnnounce, wire};
pub(super) use crate::bt::resume::wall_ms;
use crate::bt::resume::{BtResume, PeerPool, SavedResume, Tracker, TrackerSite, TrackerSource};
use crate::{EngineHandle, Error, TaskId, backoff::TRACKER, bandwidth::Meter};
use sha2::{Digest, Sha256};
use std::{
    collections::{BTreeMap, HashMap, HashSet},
    sync::{Arc, Mutex},
};
use tokio::sync::watch;
use url::Url;

/// 站点最近一次可判定的结果。返回空列表和候选全部被过滤都表示协议交换成功。
#[derive(Debug, Clone, Copy, PartialEq, Eq, serde::Serialize, serde::Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum Reachability {
    /// 尚无可判定的结果，或换网后正在等待重新通告。
    Unchecked,
    /// 获得了通过本地筛选的候选，尚不能证明 Peer 可连接。
    Available,
    /// 通告成功，解析出的候选列表为空。
    Empty,
    /// 回复中有候选，但经过本地筛选后没有可交付的地址。
    Filtered,
    /// 站点 URL 或目标地址未通过访问策略检查。
    Blocked,
    /// 站点拒绝通告或返回不接受的 HTTP 状态。
    Rejected,
    /// 解析地址或等待站点响应时超时。
    Timeout,
    /// 网络 I/O 失败，未完成本次交换。
    Unreachable,
    /// 响应格式不合法或超过协议实现的限制。
    InvalidResponse,
}

impl Reachability {
    /// 只有能归因于站点或访问策略的错误才更新可达性，避免把本地资源紧张计为站点故障。
    pub(super) fn failure(error: Failure) -> Option<Self> {
        Some(match error {
            Failure::Timeout => Self::Timeout,
            Failure::Io(_) => Self::Unreachable,
            Failure::Untrusted => Self::Blocked,
            Failure::Rejected => Self::Rejected,
            Failure::Malformed => Self::InvalidResponse,
            // 本机名额不足、暂停、换网等均无法证明远端不可达。
            _ => return None,
        })
    }
}

/// 单个站点在一个寻址版本上的脱敏快照。编号只在对应任务内有效。
#[derive(Debug, Clone, Copy, PartialEq, Eq, serde::Serialize, serde::Deserialize)]
pub struct TrackerStatus {
    /// 在去重后的任务列表中从 1 开始编号，种子按层展开。随机排列和成功前移不改变编号。
    pub index: usize,
    /// 是否已有在途请求。仅用于运行时和对外查询。
    pub in_flight: bool,
    /// 保持对外 JSON 字段平铺，同时复用通告历史的定义。
    #[serde(flatten)]
    pub announce: TrackerAnnounce,
}

impl std::ops::Deref for TrackerStatus {
    type Target = TrackerAnnounce;

    fn deref(&self) -> &Self::Target {
        &self.announce
    }
}

impl std::ops::DerefMut for TrackerStatus {
    fn deref_mut(&mut self) -> &mut Self::Target {
        &mut self.announce
    }
}

/// 一次增量更新的分类结果。total 是更新后的任务地址数，Hybrid 不重复计算。
#[derive(Default, serde::Serialize)]
pub struct UpdateResult {
    /// 本次实际追加的站点数。
    pub added: usize,
    /// 规范化后与已有地址或本批先前已加入地址重复的条数。
    pub duplicated: usize,
    /// 无法解析或未通过协议及参数校验的条数。
    pub invalid: usize,
    /// 缺少客户端或未获 URL 访问授权的条数，尚未检查 DNS 结果。
    pub blocked: usize,
    /// 已通过校验，但因任务地址数达到上限而未加入的条数。
    pub exceeded: usize,
    /// 更新后的去重地址总数，两个寻址版本共用一份。
    pub total: usize,
    /// 更新后生效的完成后通告开关，未指定时沿用原值。
    pub announce_after_complete: bool,
}

/// 各寻址版本共用的任务配置。只在列表末尾追加地址，避免已有站点编号变化。
#[derive(Clone)]
pub(super) struct Options {
    /// 按站点编号排列，原始地址在前，手动追加的地址在后。
    pub sites: Vec<TrackerSite>,
    /// 控制完成后的定期通告，独立于 Peer 上传策略。
    pub announce: bool,
}

impl Options {
    /// 会话仍然只接收已授权的地址，不需要关心恢复快照的格式。
    pub(super) fn urls(&self) -> Vec<Arc<Url>> {
        self.sites.iter().map(|site| site.url.clone()).collect()
    }
}

/// 管理层和通告会话共享的单站统计，按寻址版本和站点编号索引。
pub(super) struct Sample {
    /// 保留历史流量基数和最近一次结算的状态。
    pub status: TrackerStatus,
    /// 本次运行的实时套接字计数，读取快照时再与历史基数相加。
    pub meter: Meter,
}

impl Sample {
    /// 只在副本上合并流量，避免连续查询或保存时重复累计。
    fn snapshot(&self) -> TrackerStatus {
        let mut s = self.status;
        let live = self.meter.snapshot();
        s.traffic.sent = s.traffic.sent.saturating_add(live.sent);
        s.traffic.received = s.traffic.received.saturating_add(live.received);
        s
    }
}

/// 同一 URL 在不同寻址版本下分别计量，站点编号从 1 开始。
#[derive(Default)]
struct Samples {
    // 空列表也要保留任务的寻址版本，不能从已有站点的统计反推。
    enabled: [bool; 2],
    rows: BTreeMap<(Swarm, usize), Arc<Mutex<Sample>>>,
}

impl TrackerStatus {
    fn unchecked(index: usize, swarm: Swarm) -> Self {
        Self {
            index,
            in_flight: false,
            announce: TrackerAnnounce::unchecked(swarm),
        }
    }
}

impl Samples {
    fn enable(&mut self, swarms: [bool; 2], count: usize) {
        for (slot, swarm) in [Swarm::V1, Swarm::V2].into_iter().enumerate() {
            if swarms[slot] && !self.enabled[slot] {
                self.enabled[slot] = true;
                for index in 1..=count {
                    self.get_or_create(swarm, index);
                }
            }
        }
    }

    fn get_or_create(&mut self, swarm: Swarm, index: usize) -> &Arc<Mutex<Sample>> {
        self.rows.entry((swarm, index)).or_insert_with(|| {
            Arc::new(Mutex::new(Sample {
                meter: Meter::default(),
                status: TrackerStatus::unchecked(index, swarm),
            }))
        })
    }
}

/// 任务级 Tracker 配置与统计。任务暂停时仍可查询，活动会话共享同一份配置。
pub(crate) struct Plan {
    /// 配置提交后通知正在等待的各版本会话，新增地址无需等旧站点到期。
    pub(super) options: watch::Sender<Options>,
    /// 只在查找或复制统计时持锁，不跨网络或存储等待。
    samples: Mutex<Samples>,
    /// 与 Tracker 一起读写同一任务的恢复快照，离线追加站点也不能覆盖 Peer 历史。
    pub(crate) peers: Mutex<PeerPool>,
    /// 私有任务仅接受授权种子中的站点，拒绝外部追加地址。
    pub(super) private: bool,
    /// 追加站点时使用此客户端的访问策略。没有客户端时拒绝新增地址。
    client: Option<Client>,
    /// 串行化配置提交与定期保存。只保留最后一次成功落库的摘要，不常驻第二份地址和统计。
    persisted: tokio::sync::Mutex<Option<[u8; 32]>>,
    /// 合并两次保存之间的统计变化，写入失败后重新标记。
    dirty: std::sync::atomic::AtomicBool,
}

impl Plan {
    /// 增加发现额度时唤醒等待在途结果的会话。缩容不撤销已有许可。
    pub(super) fn tracker_limit(&self) -> u8 {
        // 新增或换网重置的站点也参加首轮。成功、失败和超时均算已检查。
        if self
            .samples
            .lock()
            .unwrap()
            .rows
            .values()
            .any(|s| s.lock().unwrap().status.state == Reachability::Unchecked)
        {
            crate::network::BT_TASK_CONNECTIONS
        } else {
            1
        }
    }

    /// 创建此任务独享的站点列表和统计。
    fn new(private: bool, client: Option<Client>, sites: Vec<TrackerSite>, announce: bool) -> Self {
        Self {
            private,
            client,
            options: watch::channel(Options { sites, announce }).0,
            samples: Default::default(),
            peers: Default::default(),
            persisted: Default::default(),
            dirty: true.into(),
        }
    }

    /// 供直接创建的协议会话使用，不依赖任务管理层的恢复记录。
    pub(super) fn unmanaged(private: bool) -> Arc<Self> {
        Arc::new(Self::new(private, None, vec![], true))
    }

    /// 以重新授权的原始来源为准，合并追加地址，再按完整 URL 恢复统计和重询时间。
    pub(crate) async fn load(
        h: &EngineHandle,
        id: TaskId,
        private: bool,
        client: Option<Client>,
        initial: Vec<TrackerSite>,
        announce: Option<bool>,
        swarms: [bool; 2],
    ) -> Result<Arc<Self>, Error> {
        let bytes = h.task_resume(id, None).await?;
        let saved = bytes
            .as_deref()
            .and_then(SavedResume::decode)
            .map(|resume| resume.into_current(&initial));
        // 原始来源优先。私有任务只使用重新授权的种子，不接受快照额外提供的站点。
        let mut seen = HashSet::new();
        let mut sites: Vec<_> = initial
            .into_iter()
            .filter(|site| seen.insert(site.url.clone()))
            .take(MAX_TRACKERS)
            .collect();
        if !private && let Some(resume) = &saved {
            for entry in resume.trackers.iter().take(MAX_TRACKERS) {
                if sites.len() == MAX_TRACKERS {
                    break;
                }
                let site = &entry.site;
                if site.source == TrackerSource::Manual
                    && wire::valid(&site.url)
                    && seen.insert(site.url.clone())
                {
                    sites.push(site.clone());
                }
            }
        }
        let mut plan = Self::new(
            private,
            client,
            sites,
            announce.unwrap_or_else(|| saved.as_ref().is_none_or(|s| s.announce_after_complete)),
        );
        let trackers = if let Some(saved) = saved {
            // 私有任务只能使用本次受信站点签发的候选，不保留对端地址。
            if !private {
                *plan.peers.get_mut().unwrap() = PeerPool::restore(saved.peers, swarms);
            }
            saved.trackers
        } else {
            Vec::new()
        };
        plan.restore(trackers, swarms);
        // 比较原始快照，仍允许写回失效地址清理和新退避期限。
        *plan.persisted.get_mut() = bytes.map(|raw| Sha256::digest(raw).into());
        let plan = Arc::new(plan);
        plan.flush(h, id).await?;
        Ok(plan)
    }

    /// 按站点地址和寻址版本恢复通告历史，任务列表重新排序不影响匹配。
    fn restore(&self, sites: Vec<Tracker>, swarms: [bool; 2]) {
        let mut history: HashMap<_, _> = sites
            .into_iter()
            .take(MAX_TRACKERS)
            .map(|site| (site.site.url, site.announces))
            .collect();
        let mut samples = self.samples.lock().unwrap();
        samples.enabled = swarms;
        let now = wall_ms();
        for (i, site) in self.options.borrow().sites.iter().enumerate() {
            let index = i + 1;
            let previous = history.remove(&site.url).unwrap_or_default();
            for (slot, swarm) in [Swarm::V1, Swarm::V2].into_iter().enumerate() {
                if !swarms[slot] {
                    continue;
                }
                let sample = samples.get_or_create(swarm, index);
                if let Some(mut status) = previous.iter().copied().find(|a| a.swarm == swarm) {
                    // 系统时钟回拨也不能延长失败退避。成功通告仍遵守服务端给定的时间。
                    if status.consecutive_failures > 0
                        && let Some(at) = &mut status.next_at_ms
                    {
                        let delay = TRACKER.delay(status.consecutive_failures);
                        *at = (*at).min(now.saturating_add(delay.as_millis() as u64));
                    }
                    sample.lock().unwrap().status.announce = status;
                }
            }
        }
    }

    /// 磁链可能只携带一个哈希。绑定完成后按已验证的种子补齐另一种寻址版本。
    pub(crate) fn promote(&self, swarms: [bool; 2]) {
        let mut samples = self.samples.lock().unwrap();
        let count = self.options.borrow().sites.len();
        let prior = samples.enabled;
        samples.enable(swarms, count);
        if samples.enabled != prior {
            self.changed();
        }
    }

    pub(super) fn sample(&self, swarm: Swarm, index: usize) -> Arc<Mutex<Sample>> {
        self.samples
            .lock()
            .unwrap()
            .get_or_create(swarm, index)
            .clone()
    }

    /// 按寻址版本和站点编号顺序汇总历史统计与实时流量。
    fn snapshot(&self) -> Vec<TrackerStatus> {
        self.samples
            .lock()
            .unwrap()
            .rows
            .values()
            .map(|s| s.lock().unwrap().snapshot())
            .collect()
    }

    /// 读取当前生效的完成后通告策略，不改变上传权限。
    pub(crate) fn announce_after_complete(&self) -> bool {
        self.options.borrow().announce
    }

    /// 换网后重置可达性和等待期限，保留累计次数与流量。
    pub(crate) fn network_changed(&self) {
        *self.peers.lock().unwrap() = PeerPool::default();
        for sample in self.samples.lock().unwrap().rows.values() {
            let mut sample = sample.lock().unwrap();
            let status = &mut sample.status;
            status.next_at_ms = None;
            status.consecutive_failures = 0;
            status.state = Reachability::Unchecked;
            status.elapsed_ms = None;
            status.peers = 0;
        }
        self.changed();
    }
    /// 标记统计待保存，使多次变化可由一次刷新合并写入。
    pub(crate) fn changed(&self) {
        self.dirty.store(true, std::sync::atomic::Ordering::Release);
    }

    /// 按当前站点列表生成快照，新增但尚未通告的站点也保留位置。
    fn resume(&self, options: &Options) -> BtResume {
        let samples = self.samples.lock().unwrap();
        let installed = self.options.borrow().sites.len();
        let mut trackers = Vec::with_capacity(options.sites.len());
        for (i, site) in options.sites.iter().enumerate() {
            let mut announces = Vec::new();
            for (slot, swarm) in [Swarm::V1, Swarm::V2].into_iter().enumerate() {
                if let Some(row) = samples.rows.get(&(swarm, i + 1)) {
                    announces.push(row.lock().unwrap().snapshot().announce);
                } else if i >= installed && samples.enabled[slot] {
                    // 追加配置先落库再发布，此时新站点还没有运行时统计行。
                    announces.push(TrackerAnnounce::unchecked(swarm));
                }
            }
            trackers.push(Tracker {
                site: site.clone(),
                announces,
            });
        }
        drop(samples);
        BtResume {
            announce_after_complete: options.announce,
            trackers,
            peers: if self.private {
                Vec::new()
            } else {
                self.peers.lock().unwrap().snapshot()
            },
        }
    }

    /// 通过管理层保存任务恢复数据，相同内容不重复落库。
    async fn save(
        &self,
        h: &EngineHandle,
        id: TaskId,
        options: &Options,
        persisted: &mut Option<[u8; 32]>,
    ) -> Result<(), Error> {
        let resume = self.resume(options);
        let data = serde_json::to_vec(&resume).map_err(|_| Error::InvalidInput)?;
        let digest = Sha256::digest(&data).into();
        if *persisted == Some(digest) {
            return Ok(());
        }
        h.task_resume(id, Some(data)).await?;
        *persisted = Some(digest);
        Ok(())
    }

    /// 仅保存已变化的统计。先清除标记，写入期间的新变化留待下一次刷新。
    pub(crate) async fn flush(&self, h: &EngineHandle, id: TaskId) -> Result<(), Error> {
        let mut persisted = self.persisted.lock().await;
        if self.dirty.swap(false, std::sync::atomic::Ordering::AcqRel) {
            let options = self.options.borrow().clone();
            if let Err(e) = self.save(h, id, &options, &mut persisted).await {
                self.changed();
                return Err(e);
            }
        }
        Ok(())
    }

    /// 只追加合法且未收录的公开地址，可同时修改完成后的通告策略。
    /// 先持久化再发布配置，重复添加不会重置已有站点的退避、计量或在途状态。
    pub(crate) async fn update(
        &self,
        h: &EngineHandle,
        id: TaskId,
        urls: Vec<String>,
        announce: Option<bool>,
    ) -> Result<UpdateResult, Error> {
        if self.private && !urls.is_empty() {
            return Err(Error::Blocked);
        }
        if urls.len() > 4096 {
            return Err(Error::InvalidInput);
        }
        let mut persisted = self.persisted.lock().await;
        let mut options = self.options.borrow().clone();
        let mut result = UpdateResult::default();
        let mut seen: HashSet<_> = options.sites.iter().map(|site| site.url.clone()).collect();
        for raw in urls {
            let Some(url) = wire::parse_url(&raw).filter(wire::valid) else {
                result.invalid += 1;
                continue;
            };
            if seen.contains(&url) {
                result.duplicated += 1;
                continue;
            }
            if self
                .client
                .as_ref()
                .is_none_or(|c| !(c.settings.tracker)(&url, None))
            {
                result.blocked += 1;
                continue;
            }
            if options.sites.len() >= MAX_TRACKERS {
                result.exceeded += 1;
                continue;
            }
            let site = TrackerSite::manual(url);
            seen.insert(site.url.clone());
            options.sites.push(site);
            result.added += 1;
        }
        result.total = options.sites.len();
        result.announce_after_complete = announce.unwrap_or(options.announce);
        if result.added > 0 || result.announce_after_complete != options.announce {
            options.announce = result.announce_after_complete;
            self.save(h, id, &options, &mut persisted).await?;
            // 发布配置前一次性补齐新增行。与磁链绑定共用同一把锁，避免漏掉 Hybrid 的另一行。
            {
                let mut samples = self.samples.lock().unwrap();
                let first = result.total - result.added + 1;
                for (slot, swarm) in [Swarm::V1, Swarm::V2].into_iter().enumerate() {
                    if samples.enabled[slot] {
                        for index in first..=result.total {
                            samples.get_or_create(swarm, index);
                        }
                    }
                }
                self.options.send_replace(options);
            }
            h.network().wake_discovery();
        }
        Ok(result)
    }
}

/// 分别记录活动会话和托管配置，暂停会话后仍可查询托管任务。
#[derive(Default)]
struct Records {
    /// 以注册键防止重复通告，并记录网络代号以过滤旧网络的结果。
    active: HashMap<Registration, (u64, Arc<Plan>)>,
    /// 管理层持有的任务配置，生命周期可以跨越多次会话重建。
    managed: HashMap<TaskId, Arc<Plan>>,
}
/// 单个引擎内的 Tracker 注册表。私有任务的两个寻址版本共用一个注册键。
#[derive(Clone, Default)]
pub(crate) struct Registry(Arc<Mutex<Records>>, Arc<tokio::sync::Mutex<()>>);

impl Registry {
    /// 串行化离线读改写与驱动接入、退出，避免两个独立 Plan 先后写回旧快照。
    /// 活动连接和周期保存无需持有它。
    pub(crate) async fn configure(&self) -> tokio::sync::MutexGuard<'_, ()> {
        self.1.lock().await
    }

    /// 登记托管任务的配置，供后续创建会话及查询状态使用。
    pub(crate) fn install(&self, id: TaskId, plan: Arc<Plan>) {
        self.0.lock().unwrap().managed.insert(id, plan);
    }
    /// 取得托管配置的共享引用，独立会话没有此项。
    pub(crate) fn get(&self, id: TaskId) -> Option<Arc<Plan>> {
        self.0.lock().unwrap().managed.get(&id).cloned()
    }
    /// 移除托管配置，活动注册由会话在释放时清理。
    pub(crate) fn forget(&self, id: TaskId) {
        let mut records = self.0.lock().unwrap();
        records.managed.remove(&id);
        crate::task::registry::trim(&mut records.managed);
    }
    /// 原子检查并占用注册键。重复注册返回繁忙，保留原会话。
    pub(super) fn register(
        &self,
        key: Registration,
        epoch: u64,
        plan: Arc<Plan>,
    ) -> super::Result<()> {
        let mut records = self.0.lock().unwrap();
        if records.active.contains_key(&key) {
            return Err(Failure::Busy);
        }
        records.active.insert(key, (epoch, plan));
        Ok(())
    }
    /// 换网时只更新活动会话的网络代号，不重新创建注册项。
    pub(super) fn reset(&self, key: Registration, epoch: u64) {
        if let Some((e, _)) = self.0.lock().unwrap().active.get_mut(&key) {
            *e = epoch;
        }
    }
    /// 释放活动注册，保留托管配置供任务继续时使用。
    pub(super) fn remove(&self, key: Registration) {
        let mut records = self.0.lock().unwrap();
        records.active.remove(&key);
        crate::task::registry::trim(&mut records.active);
    }
}

/// 读取脱敏快照，不触发通告。托管任务可在暂停时查询，独立会话只返回当前网络的结果。
pub fn statuses(handle: &EngineHandle, id: TaskId) -> Vec<TrackerStatus> {
    live_statuses(handle, id).unwrap_or_default()
}

fn live_statuses(handle: &EngineHandle, id: TaskId) -> Option<Vec<TrackerStatus>> {
    let epoch = handle.network().epoch();
    let records = handle.bt.trackers.0.lock().unwrap();
    if let Some(plan) = records.managed.get(&id) {
        return Some(plan.snapshot());
    }
    let mut active = [None, Some(Swarm::V1), Some(Swarm::V2)]
        .into_iter()
        .filter_map(|s| records.active.get(&(id, s)))
        .filter(|(e, _)| *e == epoch)
        .peekable();
    active.peek()?;
    Some(active.flat_map(|(_, plan)| plan.snapshot()).collect())
}

/// 已登记且列表为空也以当前配置为准，避免展示过期的站点。
pub(crate) async fn task_statuses(
    handle: &EngineHandle,
    id: TaskId,
) -> Result<Vec<TrackerStatus>, Error> {
    if let Some(rows) = live_statuses(handle, id) {
        return Ok(rows);
    }
    Ok(SavedResume::read_trackers(handle, id)
        .await?
        .map(|saved| saved.statuses())
        .unwrap_or_default())
}

/// 仅供本机站点面板。只取协议和主机端口，私有路径和查询参数不离开内核。
pub(crate) async fn task_endpoints(
    handle: &EngineHandle,
    id: TaskId,
) -> Result<Vec<String>, Error> {
    let endpoint = |site: &TrackerSite| {
        let url = &site.url;
        format!(
            "{}://{}",
            url.scheme(),
            &url[url::Position::BeforeHost..url::Position::AfterPort]
        )
    };
    if let Some(plan) = handle.bt.trackers.get(id) {
        return Ok(plan.options.borrow().sites.iter().map(endpoint).collect());
    }
    // v7 只有摘要，不能按顺序猜测。
    Ok(match SavedResume::read_trackers(handle, id).await? {
        Some(SavedResume::Current(data)) => data
            .trackers
            .iter()
            .take(MAX_TRACKERS)
            .map(|t| endpoint(&t.site))
            .collect(),
        _ => vec![],
    })
}

pub(crate) async fn saved_announce(
    handle: &EngineHandle,
    id: TaskId,
) -> Result<Option<bool>, Error> {
    handle.saved_announce(id).await
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::{
        bt::Magnet,
        controller::{Config, Slots},
        transfer::WindowConfig,
    };

    const A: &str = "https://tracker.example/announce?id=a";
    const B: &str = "https://tracker.example/announce?id=b";
    const C: &str = "https://tracker.example/announce?id=c";

    fn plan(addresses: &[&str]) -> Plan {
        let sites = addresses
            .iter()
            .map(|u| TrackerSite::manual(Url::parse(u).unwrap()))
            .collect();
        Plan::new(false, None, sites, true)
    }

    #[test]
    fn maintenance_waits_for_both_swarms_and_reopens_for_new_sites() {
        let p = plan(&[]);
        let a = p.sample(Swarm::V1, 1);
        let b = p.sample(Swarm::V2, 1);
        a.lock().unwrap().status.state = Reachability::Available;
        assert_eq!(p.tracker_limit(), 20);
        b.lock().unwrap().status.state = Reachability::Timeout;
        assert_eq!(p.tracker_limit(), 1);
        p.sample(Swarm::V1, 2);
        assert_eq!(p.tracker_limit(), 20);
    }

    fn config() -> Config {
        Config {
            slots: Slots {
                downloads: 1,
                uploads: 1,
            },
            windows: WindowConfig {
                requests: 2,
                task_requests: 1,
                bytes: 256,
                disk_jobs: 1,
                disk_high: 128,
                disk_low: 32,
            },
            queue_capacity: 8.try_into().unwrap(),
            completed_history: 8.try_into().unwrap(),
        }
    }

    #[tokio::test]
    async fn offline_restart_reads_redacted_history_without_loading_a_plan() {
        let dir = tempfile::tempdir().unwrap();
        let path = dir.path().join("kernel.db");
        let config = config();
        let (h, worker) = EngineHandle::open(config, path.clone()).await.unwrap();
        h.set_online(false).await.unwrap();
        let magnet = Magnet::parse(&format!("magnet:?xt=urn:btih:{}", "ab".repeat(20))).unwrap();
        let id = magnet.add(&h, dir.path(), true).await.unwrap().id();
        assert_eq!(saved_announce(&h, id).await.unwrap(), None);
        assert!(task_statuses(&h, id).await.unwrap().is_empty());
        let old = plan(&[A, B]);
        old.sample(Swarm::V1, 2).lock().unwrap().status.requests = 4;
        old.sample(Swarm::V2, 1).lock().unwrap().status.in_flight = true;
        let saved = old.resume(&Options {
            sites: vec![
                TrackerSite::manual(Url::parse(A).unwrap()),
                TrackerSite::manual(Url::parse(B).unwrap()),
            ],
            announce: false,
        });
        let bytes = serde_json::to_vec(&saved).unwrap();
        h.task_resume(id, Some(bytes.clone())).await.unwrap();
        h.shutdown().await.unwrap();
        worker.await.unwrap();

        let (h, worker) = EngineHandle::open(config, path).await.unwrap();
        h.set_online(false).await.unwrap();
        assert_eq!(saved_announce(&h, id).await.unwrap(), Some(false));
        let rows = task_statuses(&h, id).await.unwrap();
        assert_eq!(rows.len(), 2);
        assert_eq!(
            task_endpoints(&h, id).await.unwrap(),
            ["https://tracker.example"; 2]
        );
        assert_eq!(
            (rows[0].swarm, rows[0].index, rows[0].requests),
            (Swarm::V1, 2, 4)
        );
        assert_eq!(
            (rows[1].swarm, rows[1].index, rows[1].in_flight),
            (Swarm::V2, 1, false)
        );
        assert!(
            !serde_json::to_string(&rows)
                .unwrap()
                .contains("tracker.example")
        );
        assert!(h.bt.trackers.get(id).is_none());
        assert_eq!(h.task_resume(id, None).await.unwrap(), Some(bytes));
        assert_eq!(h.network().usage().recent_dials, 0);
        h.bt.trackers.install(id, Plan::unmanaged(false));
        assert!(task_statuses(&h, id).await.unwrap().is_empty());
        h.shutdown().await.unwrap();
        worker.await.unwrap();
    }

    #[tokio::test]
    async fn v7_history_can_be_queried_offline_then_upgraded_by_url() {
        use serde_json::json;
        let dir = tempfile::tempdir().unwrap();
        let path = dir.path().join("kernel.db");
        let current = dir.path().join("current.db");
        let (h, worker) = EngineHandle::open(config(), current.clone()).await.unwrap();
        let magnet =
            Magnet::parse(&format!("magnet:?xt=urn:btih:{}&tr={A}", "ab".repeat(20))).unwrap();
        let id = magnet.add(&h, dir.path(), true).await.unwrap().id();
        h.shutdown().await.unwrap();
        worker.await.unwrap();

        // 模拟旧库。故意调换顺序并保留在途标志，只有 URL 摘要能正确关联历史。
        let next = wall_ms() + 600_000;
        let legacy = |url: &str, requests: u64| {
            json!({
                "key": Sha256::digest(url).as_slice(),
                "v1": {
                    "swarm": "V1", "state": "empty", "index": 99, "in_flight": true,
                    "peers": 0, "elapsed_ms": 22, "next_at_ms": next, "consecutive_failures": 0,
                    "requests": requests, "successes": requests, "failures": 0, "timeouts": 0,
                    "peers_received": 0, "peers_accepted": 0, "traffic": {"sent": 77, "received": 90}
                },
                "v2": null
            })
        };
        let bytes = serde_json::to_vec(&json!({
            "additions": [B], "announce": false, "sites": [legacy(B, 3), legacy(A, 6)]
        }))
        .unwrap();
        {
            let db = rusqlite::Connection::open(&path).unwrap();
            db.execute_batch(include_str!("../../storage/database/tests/v7.sql"))
                .unwrap();
            db.execute("ATTACH DATABASE ?1 AS current", [current.to_str().unwrap()])
                .unwrap();
            db.execute_batch(
                "PRAGMA application_id=0x514B444C;
                 PRAGMA user_version=7;
                 INSERT INTO kernel(singleton, namespace, settings)
                   SELECT 1, CAST((SELECT value FROM current.config WHERE key='kernel/namespace') AS INTEGER), value
                   FROM current.config WHERE key='kernel/settings';
                 INSERT INTO tasks(id,state) SELECT id,state FROM current.tasks;",
            ).unwrap();
            db.execute(
                "INSERT INTO tracker_resume VALUES(?1, ?2)",
                rusqlite::params![id.sequence(), bytes],
            )
            .unwrap();
        }
        let (h, worker) = EngineHandle::open(config(), path).await.unwrap();
        h.set_online(false).await.unwrap();
        let rows = task_statuses(&h, id).await.unwrap();
        assert_eq!(
            (rows[0].index, rows[0].requests, rows[1].requests),
            (1, 3, 6)
        );
        assert!(!rows[0].in_flight);
        assert_eq!(h.task_resume(id, None).await.unwrap(), Some(bytes));
        let plan = Plan::load(
            &h,
            id,
            false,
            None,
            vec![TrackerSite::magnet(Url::parse(A).unwrap())],
            None,
            [true, false],
        )
        .await
        .unwrap();
        let rows = plan.snapshot();
        assert_eq!((rows[0].requests, rows[1].requests), (6, 3));
        assert_eq!(rows[0].next_at_ms, Some(next));
        assert_eq!(rows[0].traffic.sent, 77);
        assert_eq!(rows[0].interval, None);
        assert!(!plan.announce_after_complete());
        let data = h.task_resume(id, None).await.unwrap().unwrap();
        let saved: BtResume = serde_json::from_slice(&data).unwrap();
        assert_eq!(saved.trackers[0].site.source, TrackerSource::Magnet);
        assert_eq!(saved.trackers[1].site.source, TrackerSource::Manual);
        assert_eq!(saved.trackers[1].site.url.as_str(), B);
        let json = std::str::from_utf8(&data).unwrap();
        assert!(!json.contains("in_flight") && !json.contains("index"));
        assert_eq!(h.network().usage().recent_dials, 0);
        h.shutdown().await.unwrap();
        worker.await.unwrap();
    }

    #[test]
    fn hybrid_history_follows_full_url_across_reordering_and_replacement() {
        let old = plan(&[A, B]);
        {
            let sample = old.sample(Swarm::V1, 1);
            let mut sample = sample.lock().unwrap();
            sample.status.requests = 7;
            sample.status.in_flight = true;
        }
        old.sample(Swarm::V2, 1).lock().unwrap().status.requests = 11;
        old.sample(Swarm::V1, 2).lock().unwrap().status.requests = 25;

        let saved = serde_json::to_value(old.resume(&old.options.borrow())).unwrap();
        assert!(saved.get("keys").is_none());
        let resume: BtResume = serde_json::from_value(saved).unwrap();
        assert_eq!(resume.trackers.len(), 2);
        assert_eq!(resume.trackers[1].announces.len(), 1);

        let current = plan(&[C, A]);
        current.restore(resume.trackers, [true, true]);
        for (swarm, requests) in [(Swarm::V1, 7), (Swarm::V2, 11)] {
            assert_eq!(current.sample(swarm, 1).lock().unwrap().status.requests, 0);
            let status = current.sample(swarm, 2).lock().unwrap().status;
            assert_eq!(
                (status.index, status.swarm, status.requests),
                (2, swarm, requests)
            );
            assert!(!status.in_flight);
        }
    }

    #[test]
    fn restore_only_shortens_failure_deadlines_and_keeps_success_intervals() {
        let old = plan(&[A, B, C]);
        let start = wall_ms();
        let long = start + 3_600_000;
        let early = start + 10_000;
        for (index, swarm, failures, at) in [
            (1, Swarm::V1, 5, Some(long)),
            (1, Swarm::V2, 0, Some(long)),
            (2, Swarm::V1, 1, Some(early)),
            (2, Swarm::V2, u8::MAX, Some(long)),
            (3, Swarm::V1, 3, Some(1)),
            (3, Swarm::V2, 3, None),
        ] {
            let sample = old.sample(swarm, index);
            let mut sample = sample.lock().unwrap();
            sample.status.consecutive_failures = failures;
            sample.status.next_at_ms = at;
            sample.status.interval = Some(120);
            sample.status.min_interval = Some(180);
            sample.status.retry_interval = (failures > 0).then_some(300);
        }
        let current = plan(&[A, B, C]);
        let bytes = serde_json::to_vec(&old.resume(&old.options.borrow())).unwrap();
        let saved: BtResume = serde_json::from_slice(&bytes).unwrap();
        current.restore(saved.trackers, [true, true]);
        let end = wall_ms();
        let status = |swarm, index| current.sample(swarm, index).lock().unwrap().status;
        for (swarm, index, failures, delay) in [
            (Swarm::V1, 1, 5, 150_000),
            (Swarm::V2, 2, u8::MAX, 1_800_000),
        ] {
            let s = status(swarm, index);
            assert_eq!(s.consecutive_failures, failures);
            assert!((start + delay..=end + delay).contains(&s.next_at_ms.unwrap()));
        }
        assert_eq!(status(Swarm::V1, 1).retry_interval, Some(300));
        let success = status(Swarm::V2, 1);
        assert_eq!(
            (
                success.interval,
                success.min_interval,
                success.retry_interval
            ),
            (Some(120), Some(180), None)
        );
        assert_eq!(success.next_at_ms, Some(long));
        assert_eq!(status(Swarm::V1, 2).next_at_ms, Some(early));
        assert_eq!(status(Swarm::V1, 3).next_at_ms, Some(1));
        assert_eq!(status(Swarm::V2, 3).next_at_ms, None);
    }

    #[test]
    fn verified_hybrid_promotes_the_missing_swarm_without_resetting_history() {
        let plan = plan(&[A]);
        plan.restore(vec![], [true, false]);
        plan.sample(Swarm::V1, 1).lock().unwrap().status.requests = 3;
        plan.promote([true, true]);
        plan.promote([true, true]);
        let statuses = plan.snapshot();
        assert_eq!(statuses.len(), 2);
        assert_eq!((statuses[0].swarm, statuses[0].requests), (Swarm::V1, 3));
        assert_eq!((statuses[1].swarm, statuses[1].requests), (Swarm::V2, 0));
    }

    #[test]
    fn grouped_resume_preserves_policy_and_only_restores_enabled_swarm() {
        let old = plan(&[]);
        old.sample(Swarm::V1, 1).lock().unwrap().status.requests = 5;
        old.sample(Swarm::V2, 1).lock().unwrap().status.requests = 9;
        let saved = old.resume(&Options {
            sites: vec![TrackerSite::manual(Url::parse(A).unwrap())],
            announce: false,
        });
        let resume: BtResume =
            serde_json::from_slice(&serde_json::to_vec(&saved).unwrap()).unwrap();
        assert!(!resume.announce_after_complete);
        assert_eq!(resume.trackers[0].site.url.as_str(), A);
        let current = plan(&[A]);
        current.restore(resume.trackers, [false, true]);
        let statuses = current.snapshot();
        assert_eq!(statuses.len(), 1);
        assert_eq!((statuses[0].swarm, statuses[0].requests), (Swarm::V2, 9));
    }

    #[test]
    fn ungrouped_snapshot_cannot_supply_tracker_addresses_or_policy() {
        let raw = serde_json::json!({
            "keys": [], "sites": [], "additions": [A], "announce": false
        });
        assert!(SavedResume::decode(&serde_json::to_vec(&raw).unwrap()).is_none());
    }

    #[test]
    fn unregistering_tasks_releases_plans_and_trims_both_indexes() {
        let registry = Registry::default();
        let plan = Plan::unmanaged(false);
        for i in 0..4096 {
            let id = TaskId(1, i);
            registry.install(id, plan.clone());
            registry
                .register((id, Some(Swarm::V1)), 1, plan.clone())
                .unwrap();
        }
        assert_eq!(Arc::strong_count(&plan), 8193);
        for i in 0..4096 {
            let id = TaskId(1, i);
            registry.forget(id);
            registry.remove((id, Some(Swarm::V1)));
        }
        let records = registry.0.lock().unwrap();
        assert_eq!(Arc::strong_count(&plan), 1);
        assert!(records.managed.is_empty() && records.active.is_empty());
        assert!(records.managed.capacity() <= 32 && records.active.capacity() <= 32);
    }
}
