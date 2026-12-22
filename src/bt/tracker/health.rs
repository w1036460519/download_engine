//! 复用真实通告判定可用性。对外仅发布脱敏状态，恢复快照由任务管理器保存。
use super::{Client, Failure, MAX_TRACKERS, Registration, Swarm, wire};
use crate::{EngineHandle, TaskId, backoff::TRACKER};
use sha2::{Digest, Sha256};
use std::{
    collections::{BTreeMap, HashMap, HashSet},
    sync::{Arc, Mutex},
};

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
    /// Hybrid 任务的 v1 和 v2 分开通告、分开计量。
    pub swarm: Swarm,
    /// 最近一次可达性判断，当前是否正在请求另看 in_flight。
    pub state: Reachability,
    /// 最近一次常规或生命周期通告接纳的候选数，成功停止时保留原值。
    pub peers: usize,
    /// 最近一次已结算请求的耗时，单位为毫秒，包含地址解析和网络交互。
    pub elapsed_ms: Option<u64>,
    /// 保存和展示用的 Unix 毫秒时间。实际排队用单调时钟，生命周期事件可提前触发。
    pub next_at_ms: Option<u64>,
    /// 请求是否已取得网络许可且尚未结算。重启后不能恢复旧请求。
    #[serde(default, skip_deserializing)]
    pub in_flight: bool,
    /// 本站连续失败次数，用于计算退避，成功回复后清零。
    pub consecutive_failures: u8,
    /// 已结算的通告次数，包括完成和停止事件，不含本地取消和额度不足。
    pub requests: u64,
    /// 收到有效回复的次数，空列表也算成功。
    pub successes: u64,
    /// 已结算失败次数，包括超时。
    pub failures: u64,
    /// 失败中由超时引起的次数。
    pub timeouts: u64,
    /// 各次回复经协议解析和单次去重后的地址数之和，可能重复计入跨轮次地址。
    pub peers_received: u64,
    /// 通过本机筛选并接纳为候选的累计次数，不代表已连接的 Peer 数量。
    pub peers_accepted: u64,
    /// 累计套接字收发字节。取消或失败前实际传输的部分也计入。
    pub traffic: crate::bandwidth::SocketBytes,
}

use crate::{Error, bandwidth::Meter};
use std::time::{SystemTime, UNIX_EPOCH};
use tokio::sync::watch;
use url::Url;

/// 返回 Unix 毫秒时间戳供展示和恢复使用。运行中的调度使用单调时钟。
pub(super) fn wall_ms() -> u64 {
    SystemTime::now()
        .duration_since(UNIX_EPOCH)
        .unwrap_or_default()
        .as_millis() as u64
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
    pub urls: Vec<Arc<Url>>,
    /// 控制完成后的定期通告，独立于 Peer 上传策略。
    pub announce: bool,
}

/// 同一站点只保存一次完整 URL 的指纹。混合种子分别保留两个通告版本的统计。
#[derive(serde::Serialize, serde::Deserialize)]
struct SavedTracker {
    key: [u8; 32],
    v1: Option<TrackerStatus>,
    v2: Option<TrackerStatus>,
}

fn tracker_key(url: &Url) -> [u8; 32] {
    Sha256::digest(url.as_str()).into()
}

/// 按任务保存的恢复数据。指纹只用于匹配统计，不能用于恢复地址授权。
#[derive(serde::Serialize, serde::Deserialize)]
#[serde(deny_unknown_fields)]
struct Resume {
    /// 手动追加站点的完整 URL，可能含访问参数，不应写入诊断日志。
    additions: Vec<String>,
    /// 恢复后是否继续对已完成任务进行常规通告。
    announce: bool,
    /// 站点顺序可以变化，恢复时只按指纹匹配。
    sites: Vec<SavedTracker>,
}

impl Resume {
    fn decode(bytes: &[u8]) -> Option<Self> {
        serde_json::from_slice(bytes).ok()
    }

    /// 与加载驱动时使用同一快照格式。只读查询不重建地址、不安装 Plan，也不写回退避时间。
    async fn read(handle: &EngineHandle, id: TaskId) -> Result<Option<Self>, Error> {
        let bytes = handle.tracker_resume(id, None).await?;
        Ok(bytes.as_deref().and_then(Self::decode))
    }

    fn statuses(&self) -> Vec<TrackerStatus> {
        let mut rows = Vec::new();
        // 与活动 Plan 的 (swarm, index) 顺序保持一致，只输出统计字段。
        for swarm in [Swarm::V1, Swarm::V2] {
            for (i, site) in self.sites.iter().take(MAX_TRACKERS).enumerate() {
                let status = match swarm {
                    Swarm::V1 => site.v1,
                    Swarm::V2 => site.v2,
                };
                if let Some(mut status) = status {
                    status.index = i + 1;
                    status.swarm = swarm;
                    rows.push(status);
                }
            }
        }
        rows
    }
}

impl SavedTracker {
    /// 将当前编号对应的两份统计归入同一站点，编号只用于本次分组。
    fn group(keys: impl Iterator<Item = [u8; 32]>, statuses: Vec<TrackerStatus>) -> Vec<Self> {
        let mut sites: Vec<_> = keys
            .take(MAX_TRACKERS)
            .map(|key| Self {
                key,
                v1: None,
                v2: None,
            })
            .collect();
        for status in statuses.into_iter().take(2 * MAX_TRACKERS) {
            let Some(site) = status.index.checked_sub(1).and_then(|i| sites.get_mut(i)) else {
                continue;
            };
            match status.swarm {
                Swarm::V1 => site.v1 = Some(status),
                Swarm::V2 => site.v2 = Some(status),
            }
        }
        sites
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
            swarm,
            state: Reachability::Unchecked,
            peers: 0,
            elapsed_ms: None,
            next_at_ms: None,
            in_flight: false,
            consecutive_failures: 0,
            requests: 0,
            successes: 0,
            failures: 0,
            timeouts: 0,
            peers_received: 0,
            peers_accepted: 0,
            traffic: Default::default(),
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
    /// 私有任务仅接受授权种子中的站点，拒绝外部追加地址。
    pub(super) private: bool,

    /// 追加站点时使用此客户端的访问策略。没有客户端时拒绝新增地址。
    client: Option<Client>,
    /// 原始来源中的地址数，用于区分需要另存完整 URL 的追加项。
    original: usize,
    /// 串行化配置提交与定期保存。只保留最后一次成功落库的摘要，不常驻第二份地址和统计。
    persisted: tokio::sync::Mutex<Option<[u8; 32]>>,
    /// 合并两次保存之间的统计变化，写入失败后重新标记。
    dirty: std::sync::atomic::AtomicBool,
}

impl Plan {
    /// 以初始地址数划定原始站点和后续追加站点的边界。
    fn new(private: bool, client: Option<Client>, urls: Vec<Arc<Url>>, announce: bool) -> Self {
        Self {
            private,

            client,
            original: urls.len(),
            options: watch::channel(Options { urls, announce }).0,
            samples: Default::default(),
            persisted: Default::default(),
            dirty: true.into(),
        }
    }

    /// 供直接创建的协议会话使用，不依赖任务管理层的恢复记录。
    pub(super) fn unmanaged(private: bool) -> Arc<Self> {
        Arc::new(Self::new(private, None, vec![], true))
    }

    /// 以重新授权的原始来源为准，合并追加地址，再按 URL 指纹恢复统计和重询时间。
    pub(crate) async fn load(
        h: &EngineHandle,
        id: TaskId,
        private: bool,
        client: Option<Client>,
        initial: Vec<Url>,
        announce: Option<bool>,
        swarms: [bool; 2],
    ) -> Result<Arc<Self>, Error> {
        let bytes = h.tracker_resume(id, None).await?;
        let saved = bytes.as_deref().and_then(Resume::decode);
        let mut urls = Vec::new();
        let mut seen = HashSet::new();
        // 原始来源优先。私有地址只取自重新授权的种子，快照不提供额外地址。
        for u in initial {
            if seen.insert(u.clone()) {
                urls.push(Arc::new(u));
            }
        }
        let original = urls.len();
        if !private && let Some(resume) = &saved {
            for raw in resume.additions.iter().take(MAX_TRACKERS) {
                let Some(u) = wire::parse_url(raw).filter(wire::valid) else {
                    continue;
                };
                if urls.len() < MAX_TRACKERS && seen.insert(u.clone()) {
                    urls.push(Arc::new(u));
                }
            }
        }
        let mut plan = Self::new(
            private,
            client,
            urls,
            announce.unwrap_or_else(|| saved.as_ref().is_none_or(|s| s.announce)),
        );
        plan.original = original;
        plan.restore(saved.map(|resume| resume.sites).unwrap_or_default(), swarms);
        // 比较原始快照，仍允许写回失效地址清理和新退避期限。
        *plan.persisted.get_mut() = bytes.map(|raw| Sha256::digest(raw).into());
        let plan = Arc::new(plan);
        plan.flush(h, id).await?;
        Ok(plan)
    }

    /// 恢复历史 tracker 中的 sample 信息。
    fn restore(&self, sites: Vec<SavedTracker>, swarms: [bool; 2]) {
        let mut history: HashMap<_, _> = sites
            .into_iter()
            .take(MAX_TRACKERS)
            .map(|site| (site.key, [site.v1, site.v2]))
            .collect();
        let mut samples = self.samples.lock().unwrap();
        samples.enabled = swarms;
        let now = wall_ms();
        for (i, url) in self.options.borrow().urls.iter().enumerate() {
            let index = i + 1;
            let previous = history.remove(&tracker_key(url)).unwrap_or_default();
            for (slot, swarm) in [Swarm::V1, Swarm::V2].into_iter().enumerate() {
                if !swarms[slot] {
                    continue;
                }
                let sample = samples.get_or_create(swarm, index);
                if let Some(mut status) = previous[slot] {
                    status.index = index;
                    status.swarm = swarm;
                    status.in_flight = false;
                    // 系统时钟回拨也不能延长失败退避。成功通告仍遵守服务端给定的时间。
                    if status.consecutive_failures > 0
                        && let Some(at) = &mut status.next_at_ms
                    {
                        let delay = TRACKER.delay(status.consecutive_failures);
                        *at = (*at).min(now.saturating_add(delay.as_millis() as u64));
                    }
                    sample.lock().unwrap().status = status;
                }
            }
        }
    }

    /// 磁链可能只携带一个哈希。绑定完成后按已验证的种子补齐另一种寻址版本。
    pub(crate) fn promote(&self, swarms: [bool; 2]) {
        let mut samples = self.samples.lock().unwrap();
        let count = self.options.borrow().urls.len();
        samples.enable(swarms, count);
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
    fn resume(&self, options: &Options) -> Resume {
        Resume {
            additions: options
                .urls
                .iter()
                .skip(self.original)
                .map(|u| u.to_string())
                .collect(),
            announce: options.announce,
            sites: SavedTracker::group(
                options.urls.iter().map(|url| tracker_key(url)),
                self.snapshot(),
            ),
        }
    }

    /// 将配置和统计一起交给管理层保存。只有追加项需要额外保存完整 URL。
    async fn save(
        &self,
        h: &EngineHandle,
        id: TaskId,
        options: &Options,
        persisted: &mut Option<[u8; 32]>,
    ) -> Result<(), Error> {
        let mut resume = self.resume(options);
        let installed = self.options.borrow().urls.len();
        // 站点追加先持久化再发布。只为新站写入初始统计，旧站未启用的寻址版本仍保持空。
        if installed < resume.sites.len() {
            let [v1, v2] = self.samples.lock().unwrap().enabled;
            for (i, site) in resume.sites.iter_mut().enumerate().skip(installed) {
                site.v1 = v1.then(|| TrackerStatus::unchecked(i + 1, Swarm::V1));
                site.v2 = v2.then(|| TrackerStatus::unchecked(i + 1, Swarm::V2));
            }
        }
        let data = serde_json::to_vec(&resume).map_err(|_| Error::InvalidInput)?;
        let digest = Sha256::digest(&data).into();
        if *persisted == Some(digest) {
            return Ok(());
        }
        h.tracker_resume(id, Some(data)).await?;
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
        let mut seen: HashSet<_> = options.urls.iter().cloned().collect();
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
            if options.urls.len() >= MAX_TRACKERS {
                result.exceeded += 1;
                continue;
            }
            let url = Arc::new(url);
            seen.insert(url.clone());
            options.urls.push(url);
            result.added += 1;
        }
        result.total = options.urls.len();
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
pub(crate) struct Registry(Arc<Mutex<Records>>);

impl Registry {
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
    Ok(Resume::read(handle, id)
        .await?
        .map(|saved| saved.statuses())
        .unwrap_or_default())
}

pub(crate) async fn saved_announce(
    handle: &EngineHandle,
    id: TaskId,
) -> Result<Option<bool>, Error> {
    Ok(Resume::read(handle, id).await?.map(|saved| saved.announce))
}

#[cfg(test)]
mod tests {
    use super::*;

    const A: &str = "https://tracker.example/announce?id=a";
    const B: &str = "https://tracker.example/announce?id=b";
    const C: &str = "https://tracker.example/announce?id=c";

    fn plan(addresses: &[&str]) -> Plan {
        let urls = addresses
            .iter()
            .map(|u| Arc::new(Url::parse(u).unwrap()))
            .collect();
        Plan::new(false, None, urls, true)
    }

    #[tokio::test]
    async fn offline_restart_reads_redacted_history_without_loading_a_plan() {
        use crate::{
            bt::Magnet,
            controller::{Config, Slots},
            transfer::WindowConfig,
        };
        let dir = tempfile::tempdir().unwrap();
        let path = dir.path().join("kernel.db");
        let config = Config {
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
        };
        let (h, worker) = EngineHandle::open(config, path.clone()).await.unwrap();
        h.set_online(false).await.unwrap();
        let magnet = Magnet::parse(&format!("magnet:?xt=urn:btih:{}", "ab".repeat(20))).unwrap();
        let id = magnet.add(&h, dir.path(), true).await.unwrap().id();
        assert_eq!(saved_announce(&h, id).await.unwrap(), None);
        assert!(task_statuses(&h, id).await.unwrap().is_empty());
        let old = plan(&[]);
        old.restore(vec![], [true, true]);
        old.sample(Swarm::V1, 2).lock().unwrap().status.requests = 4;
        old.sample(Swarm::V2, 1).lock().unwrap().status.in_flight = true;
        let saved = old.resume(&Options {
            urls: vec![
                Arc::new(Url::parse(A).unwrap()),
                Arc::new(Url::parse(B).unwrap()),
            ],
            announce: false,
        });
        let bytes = serde_json::to_vec(&saved).unwrap();
        h.tracker_resume(id, Some(bytes.clone())).await.unwrap();
        h.shutdown().await.unwrap();
        worker.await.unwrap();

        let (h, worker) = EngineHandle::open(config, path).await.unwrap();
        h.set_online(false).await.unwrap();
        assert_eq!(saved_announce(&h, id).await.unwrap(), Some(false));
        let rows = task_statuses(&h, id).await.unwrap();
        assert_eq!(rows.len(), 2);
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
        assert_eq!(h.tracker_resume(id, None).await.unwrap(), Some(bytes));
        assert_eq!(h.network().usage().recent_dials, 0);
        h.bt.trackers.install(id, Plan::unmanaged(false));
        assert!(task_statuses(&h, id).await.unwrap().is_empty());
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
        let resume: Resume = serde_json::from_value(saved).unwrap();
        assert_eq!(resume.sites.len(), 2);
        assert!(resume.sites[1].v2.is_none());

        let current = plan(&[C, A]);
        current.restore(resume.sites, [true, true]);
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
        }
        let current = plan(&[A, B, C]);
        current.restore(old.resume(&old.options.borrow()).sites, [true, true]);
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
        assert_eq!(status(Swarm::V2, 1).next_at_ms, Some(long));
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
            urls: vec![Arc::new(Url::parse(A).unwrap())],
            announce: false,
        });
        let resume: Resume = serde_json::from_slice(&serde_json::to_vec(&saved).unwrap()).unwrap();
        assert!(!resume.announce);
        assert_eq!(resume.additions, [A]);
        let current = plan(&[A]);
        current.restore(resume.sites, [false, true]);
        let statuses = current.snapshot();
        assert_eq!(statuses.len(), 1);
        assert_eq!((statuses[0].swarm, statuses[0].requests), (Swarm::V2, 9));
    }

    #[test]
    fn ungrouped_snapshot_cannot_supply_tracker_addresses_or_policy() {
        let raw = serde_json::json!({
            "keys": [], "sites": [], "additions": [A], "announce": false
        });
        assert!(serde_json::from_value::<Resume>(raw).is_err());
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
