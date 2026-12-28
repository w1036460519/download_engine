//! 复用真实通告判定可用性。对外仅发布脱敏状态，恢复快照由任务管理器保存。
use super::{Client, Failure, MAX_TRACKERS, Registration, Swarm, TrackerAnnounce, wire};
pub(super) use crate::bt::resume::wall_ms;
use crate::bt::resume::{BtResume, PeerPool, SavedResume, Tracker, TrackerSite, TrackerSource};
use crate::{EngineHandle, Error, TaskId, backoff::TRACKER};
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

/// 同一 URL 在不同寻址版本下分别调度，站点编号从 1 开始。
#[derive(Default)]
struct Schedules {
    // 空列表也要保留任务的寻址版本，不能从已有站点的记录反推。
    enabled: [bool; 2],
    rows: BTreeMap<(Swarm, usize), Arc<Mutex<TrackerAnnounce>>>,
}

impl Schedules {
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

    fn get_or_create(&mut self, swarm: Swarm, index: usize) -> &Arc<Mutex<TrackerAnnounce>> {
        self.rows
            .entry((swarm, index))
            .or_insert_with(|| Arc::new(Mutex::new(TrackerAnnounce::unchecked(swarm))))
    }
}

/// 任务级 Tracker 配置与调度状态。任务暂停时仍可查询，活动会话共享同一份配置。
pub(crate) struct Plan {
    /// 配置提交后通知正在等待的各版本会话，新增地址无需等旧站点到期。
    pub(super) options: watch::Sender<Options>,
    /// 只在查找或复制调度状态时持锁，不跨网络或存储等待。
    schedules: Mutex<Schedules>,
    // 宿主只保存站点配置与候选 Peer，每轮运行重新评估站点间隔。
    volatile_schedules: bool,
    /// 与 Tracker 一起读写同一任务的恢复快照，离线追加站点也不能覆盖 Peer 历史。
    pub(crate) peers: Mutex<PeerPool>,
    /// 私有任务仅接受授权种子中的站点，拒绝外部追加地址。
    pub(super) private: bool,
    /// 追加站点时使用此客户端的访问策略。没有客户端时拒绝新增地址。
    client: Option<Client>,
    /// 串行化配置提交与定期保存。只保留最后一次成功落库的摘要，不常驻第二份恢复数据。
    persisted: tokio::sync::Mutex<Option<[u8; 32]>>,
    /// 合并两次保存之间的调度变化，写入失败后重新标记。
    dirty: std::sync::atomic::AtomicBool,
}

impl Plan {
    /// 增加发现额度时唤醒等待在途结果的会话。缩容不撤销已有许可。
    pub(super) fn tracker_limit(&self) -> u8 {
        // 新增或换网重置的站点也参加首轮。成功、失败和超时均算已检查。
        if self
            .schedules
            .lock()
            .unwrap()
            .rows
            .values()
            .any(|s| s.lock().unwrap().state == Reachability::Unchecked)
        {
            crate::network::BT_TRACKERS
        } else {
            1
        }
    }

    /// 创建此任务独享的站点列表和调度状态。
    fn new(private: bool, client: Option<Client>, sites: Vec<TrackerSite>, announce: bool) -> Self {
        Self {
            private,
            client,
            options: watch::channel(Options { sites, announce }).0,
            schedules: Default::default(),
            volatile_schedules: false,
            peers: Default::default(),
            persisted: Default::default(),
            dirty: true.into(),
        }
    }

    /// 供直接创建的协议会话使用，不依赖任务管理层的恢复记录。
    pub(super) fn unmanaged(private: bool) -> Arc<Self> {
        Arc::new(Self::new(private, None, vec![], true))
    }

    /// 以重新授权的原始来源为准，合并追加地址，再按完整 URL 恢复退避和重询时间。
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
        plan.volatile_schedules = h.network().task_scoped();
        plan.restore(
            if plan.volatile_schedules {
                Vec::new()
            } else {
                trackers
            },
            swarms,
        );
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
        let mut schedules = self.schedules.lock().unwrap();
        schedules.enabled = swarms;
        let now = wall_ms();
        for (i, site) in self.options.borrow().sites.iter().enumerate() {
            let index = i + 1;
            let previous = history.remove(&site.url).unwrap_or_default();
            for (slot, swarm) in [Swarm::V1, Swarm::V2].into_iter().enumerate() {
                if !swarms[slot] {
                    continue;
                }
                let schedule = schedules.get_or_create(swarm, index);
                if let Some(mut status) = previous.iter().copied().find(|a| a.swarm == swarm) {
                    // 系统时钟回拨也不能延长失败退避。成功通告仍遵守服务端给定的时间。
                    if status.consecutive_failures > 0
                        && let Some(at) = &mut status.next_at_ms
                    {
                        let delay = TRACKER.delay(status.consecutive_failures);
                        *at = (*at).min(now.saturating_add(delay.as_millis() as u64));
                    }
                    *schedule.lock().unwrap() = status;
                }
            }
        }
    }

    /// 磁链可能只携带一个哈希。绑定完成后按已验证的种子补齐另一种寻址版本。
    pub(crate) fn promote(&self, swarms: [bool; 2]) {
        let mut schedules = self.schedules.lock().unwrap();
        let count = self.options.borrow().sites.len();
        let prior = schedules.enabled;
        schedules.enable(swarms, count);
        if schedules.enabled != prior {
            self.changed();
        }
    }

    pub(super) fn schedule(&self, swarm: Swarm, index: usize) -> Arc<Mutex<TrackerAnnounce>> {
        self.schedules
            .lock()
            .unwrap()
            .get_or_create(swarm, index)
            .clone()
    }

    #[cfg(test)]
    fn snapshot(&self) -> Vec<TrackerAnnounce> {
        self.schedules
            .lock()
            .unwrap()
            .rows
            .values()
            .map(|s| *s.lock().unwrap())
            .collect()
    }

    /// 读取当前生效的完成后通告策略，不改变上传权限。
    pub(crate) fn announce_after_complete(&self) -> bool {
        self.options.borrow().announce
    }

    pub(crate) fn reset_schedules(&self) {
        for row in self.schedules.lock().unwrap().rows.values() {
            let mut schedule = row.lock().unwrap();
            *schedule = TrackerAnnounce::unchecked(schedule.swarm);
        }
    }

    /// 换网后重置可达性和等待期限，保留此前是否通告过的标记。
    pub(crate) fn network_changed(&self) {
        *self.peers.lock().unwrap() = PeerPool::default();
        for schedule in self.schedules.lock().unwrap().rows.values() {
            let mut schedule = schedule.lock().unwrap();
            let status = &mut *schedule;
            status.next_at_ms = None;
            status.consecutive_failures = 0;
            status.state = Reachability::Unchecked;
        }
        self.changed();
    }
    /// 标记调度状态待保存，使多次变化可由一次刷新合并写入。
    pub(crate) fn changed(&self) {
        self.dirty.store(true, std::sync::atomic::Ordering::Release);
    }

    /// 按当前站点列表生成快照，新增但尚未通告的站点也保留位置。
    fn resume(&self, options: &Options) -> BtResume {
        let schedules = self.schedules.lock().unwrap();
        let installed = self.options.borrow().sites.len();
        let mut trackers = Vec::with_capacity(options.sites.len());
        for (i, site) in options.sites.iter().enumerate() {
            if self.volatile_schedules {
                trackers.push(Tracker {
                    site: site.clone(),
                    announces: Vec::new(),
                });
                continue;
            }
            let mut announces = Vec::new();
            for (slot, swarm) in [Swarm::V1, Swarm::V2].into_iter().enumerate() {
                if let Some(row) = schedules.rows.get(&(swarm, i + 1)) {
                    announces.push(*row.lock().unwrap());
                } else if i >= installed && schedules.enabled[slot] {
                    // 追加配置先落库再发布，此时新站点还没有调度记录。
                    announces.push(TrackerAnnounce::unchecked(swarm));
                }
            }
            trackers.push(Tracker {
                site: site.clone(),
                announces,
            });
        }
        drop(schedules);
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

    /// 仅保存已变化的恢复数据。先清除标记，写入期间的新变化留待下一次刷新。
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
    /// 先持久化再发布配置，重复添加不会重置已有站点的退避、通告记录或在途状态。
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
                .is_none_or(|c| !(c.0.settings.tracker)(&url, None))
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
                let mut schedules = self.schedules.lock().unwrap();
                let first = result.total - result.added + 1;
                for (slot, swarm) in [Swarm::V1, Swarm::V2].into_iter().enumerate() {
                    if schedules.enabled[slot] {
                        for index in first..=result.total {
                            schedules.get_or_create(swarm, index);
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

/// 活动注册只检查重复通告，托管配置独立于单次会话。
#[derive(Default)]
struct Records {
    active: HashSet<Registration>,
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

    /// 登记托管任务的配置，供后续创建会话使用。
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
    pub(super) fn register(&self, key: Registration) -> super::Result<()> {
        if !self.0.lock().unwrap().active.insert(key) {
            return Err(Failure::Busy);
        }
        Ok(())
    }
    /// 释放活动注册，保留托管配置供任务继续时使用。
    pub(super) fn remove(&self, key: Registration) {
        let mut records = self.0.lock().unwrap();
        records.active.remove(&key);
        if records.active.capacity() > 32 && records.active.len() < records.active.capacity() / 4 {
            records.active.shrink_to_fit();
        }
    }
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
        let a = p.schedule(Swarm::V1, 1);
        let b = p.schedule(Swarm::V2, 1);
        a.lock().unwrap().state = Reachability::Available;
        assert_eq!(p.tracker_limit(), 20);
        b.lock().unwrap().state = Reachability::Timeout;
        assert_eq!(p.tracker_limit(), 1);
        p.schedule(Swarm::V1, 2);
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
    async fn offline_policy_read_does_not_load_a_plan() {
        let dir = tempfile::tempdir().unwrap();
        let path = dir.path().join("kernel.db");
        let config = config();
        let (h, worker) = EngineHandle::open(config, path.clone()).await.unwrap();
        h.set_online(false).await.unwrap();
        let magnet = Magnet::parse(&format!("magnet:?xt=urn:btih:{}", "ab".repeat(20))).unwrap();
        let id = magnet.add(&h, dir.path(), true).await.unwrap().id();
        assert_eq!(saved_announce(&h, id).await.unwrap(), None);
        let old = plan(&[A, B]);
        old.schedule(Swarm::V1, 2)
            .lock()
            .unwrap()
            .consecutive_failures = 4;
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
        let saved: BtResume =
            serde_json::from_slice(&h.task_resume(id, None).await.unwrap().unwrap()).unwrap();
        assert_eq!(saved.trackers.len(), 2);
        assert_eq!(saved.trackers[1].announces[0].consecutive_failures, 4);
        assert!(h.bt.trackers.get(id).is_none());
        assert_eq!(h.task_resume(id, None).await.unwrap(), Some(bytes));
        assert_eq!(h.network().usage().recent_dials, 0);
        h.bt.trackers.install(id, Plan::unmanaged(false));
        h.shutdown().await.unwrap();
        worker.await.unwrap();
    }

    #[tokio::test]
    async fn v7_history_is_upgraded_by_url_without_display_fields() {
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
        let next = wall_ms() + 10_000;
        let legacy = |url: &str, requests: u64| {
            json!({
                "key": Sha256::digest(url).as_slice(),
                "v1": {
                    "swarm": "V1", "state": "empty", "index": 99, "in_flight": true,
                    "peers": requests, "elapsed_ms": 22, "next_at_ms": next, "consecutive_failures": requests,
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
        assert_eq!(saved_announce(&h, id).await.unwrap(), Some(false));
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
        assert_eq!(
            (rows[0].consecutive_failures, rows[1].consecutive_failures),
            (6, 3)
        );
        assert_eq!(rows[0].next_at_ms, Some(next));
        assert!(rows[0].attempted && rows[1].attempted);
        assert!(!plan.announce_after_complete());
        let data = h.task_resume(id, None).await.unwrap().unwrap();
        let saved: BtResume = serde_json::from_slice(&data).unwrap();
        assert_eq!(saved.trackers[0].site.source, TrackerSource::Magnet);
        assert_eq!(saved.trackers[1].site.source, TrackerSource::Manual);
        assert_eq!(saved.trackers[1].site.url.as_str(), B);
        let json = std::str::from_utf8(&data).unwrap();
        assert!(!json.contains("in_flight") && !json.contains("index"));
        let record: serde_json::Value = serde_json::from_slice(&data).unwrap();
        let fields = record["trackers"][0]["announces"][0].as_object().unwrap();
        assert_eq!(fields.len(), 5);
        for key in [
            "state",
            "attempted",
            "swarm",
            "consecutive_failures",
            "next_at_ms",
        ] {
            assert!(fields.contains_key(key));
        }
        assert_eq!(h.network().usage().recent_dials, 0);
        h.shutdown().await.unwrap();
        worker.await.unwrap();
    }

    #[test]
    fn hybrid_history_follows_full_url_across_reordering_and_replacement() {
        let old = plan(&[A, B]);
        {
            let schedule = old.schedule(Swarm::V1, 1);
            let mut schedule = schedule.lock().unwrap();
            schedule.consecutive_failures = 7;
        }
        old.schedule(Swarm::V2, 1)
            .lock()
            .unwrap()
            .consecutive_failures = 11;
        old.schedule(Swarm::V1, 2)
            .lock()
            .unwrap()
            .consecutive_failures = 25;

        let saved = serde_json::to_value(old.resume(&old.options.borrow())).unwrap();
        assert!(saved.get("keys").is_none());
        let resume: BtResume = serde_json::from_value(saved).unwrap();
        assert_eq!(resume.trackers.len(), 2);
        assert_eq!(resume.trackers[1].announces.len(), 1);

        let current = plan(&[C, A]);
        current.restore(resume.trackers, [true, true]);
        for (swarm, peers) in [(Swarm::V1, 7), (Swarm::V2, 11)] {
            assert_eq!(
                current
                    .schedule(swarm, 1)
                    .lock()
                    .unwrap()
                    .consecutive_failures,
                0
            );
            let status = *current.schedule(swarm, 2).lock().unwrap();
            assert_eq!((status.swarm, status.consecutive_failures), (swarm, peers));
        }
    }

    #[test]
    fn restore_only_shortens_failure_deadlines_and_keeps_success_deadlines() {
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
            let schedule = old.schedule(swarm, index);
            let mut schedule = schedule.lock().unwrap();
            schedule.consecutive_failures = failures;
            schedule.next_at_ms = at;
        }
        let current = plan(&[A, B, C]);
        let bytes = serde_json::to_vec(&old.resume(&old.options.borrow())).unwrap();
        let saved: BtResume = serde_json::from_slice(&bytes).unwrap();
        current.restore(saved.trackers, [true, true]);
        let end = wall_ms();
        let status = |swarm, index| *current.schedule(swarm, index).lock().unwrap();
        for (swarm, index, failures, delay) in [
            (Swarm::V1, 1, 5, 150_000),
            (Swarm::V2, 2, u8::MAX, 1_800_000),
        ] {
            let s = status(swarm, index);
            assert_eq!(s.consecutive_failures, failures);
            assert!((start + delay..=end + delay).contains(&s.next_at_ms.unwrap()));
        }
        let success = status(Swarm::V2, 1);
        assert_eq!(success.next_at_ms, Some(long));
        assert_eq!(status(Swarm::V1, 2).next_at_ms, Some(early));
        assert_eq!(status(Swarm::V1, 3).next_at_ms, Some(1));
        assert_eq!(status(Swarm::V2, 3).next_at_ms, None);
    }

    #[test]
    fn verified_hybrid_promotes_the_missing_swarm_without_resetting_history() {
        let plan = plan(&[A]);
        plan.restore(vec![], [true, false]);
        plan.schedule(Swarm::V1, 1)
            .lock()
            .unwrap()
            .consecutive_failures = 3;
        plan.promote([true, true]);
        plan.promote([true, true]);
        let statuses = plan.snapshot();
        assert_eq!(statuses.len(), 2);
        assert_eq!(
            (statuses[0].swarm, statuses[0].consecutive_failures),
            (Swarm::V1, 3)
        );
        assert_eq!(
            (statuses[1].swarm, statuses[1].consecutive_failures),
            (Swarm::V2, 0)
        );
    }

    #[test]
    fn grouped_resume_preserves_policy_and_only_restores_enabled_swarm() {
        let old = plan(&[]);
        old.schedule(Swarm::V1, 1)
            .lock()
            .unwrap()
            .consecutive_failures = 5;
        old.schedule(Swarm::V2, 1)
            .lock()
            .unwrap()
            .consecutive_failures = 9;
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
        assert_eq!(
            (statuses[0].swarm, statuses[0].consecutive_failures),
            (Swarm::V2, 9)
        );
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
            registry.register((id, Some(Swarm::V1))).unwrap();
        }
        assert_eq!(Arc::strong_count(&plan), 4097);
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
