//! 每个 BT 任务独享的发现历史。共享元数据和下载进度由各自的存储维护。
mod peers;
use super::{
    Swarm,
    tracker::{self, MAX_TRACKERS, Reachability, TrackerStatus},
};
use crate::{EngineHandle, Error, TaskId};
use peers::PeerEndpoint;
pub(crate) use peers::{PeerKey, PeerPool, PeerStatus, Retry};
use serde::{Deserialize, Serialize};
use std::{
    collections::HashMap,
    sync::Arc,
    time::{SystemTime, UNIX_EPOCH},
};
use url::Url;

/// 快照使用 Unix 毫秒，运行中的调度统一用单调时钟。
pub(crate) fn wall_ms() -> u64 {
    SystemTime::now()
        .duration_since(UNIX_EPOCH)
        .unwrap_or_default()
        .as_millis() as u64
}

/// 一个站点在一个资源版本下的通告历史。不持久化站点编号、在途请求或连接凭据。
#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
pub struct TrackerAnnounce {
    /// Hybrid 任务的 v1 和 v2 分开通告、分开计量。
    pub swarm: Swarm,
    /// 最近一次可达性判断，当前是否正在请求另看 in_flight。
    pub state: Reachability,
    /// 最近一次常规或生命周期通告接纳的候选数，成功停止时保留原值。
    pub peers: usize,
    /// 最近成功回复中的建议重询间隔（秒），保留站点原值。
    pub interval: Option<u64>,
    /// HTTP 站点建议的最小间隔（秒）。
    pub min_interval: Option<u64>,
    /// 最近失败回复明确指定的重试间隔（秒），仅作历史记录。
    pub retry_interval: Option<u64>,
    /// 最近一次实际开始尝试站点地址的 Unix 毫秒时间。
    pub last_announce_at: Option<u64>,
    /// 最近一次成功通告返回的做种人数，未报告时为空。
    pub seeders: Option<u32>,
    /// 最近一次成功通告返回的未完成节点数。
    pub leechers: Option<u32>,
    /// 最近一次已结算请求的耗时，单位为毫秒，包含地址解析和网络交互。
    pub elapsed_ms: Option<u64>,
    /// 保存和展示用的 Unix 毫秒时间。实际排队用单调时钟，生命周期事件可提前触发。
    pub next_at_ms: Option<u64>,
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

impl TrackerAnnounce {
    /// 还没有通告结果或等待期限，首次获取调度许可即可请求。
    pub(super) fn unchecked(swarm: Swarm) -> Self {
        Self {
            swarm,
            interval: None,
            min_interval: None,
            retry_interval: None,
            last_announce_at: None,
            seeders: None,
            leechers: None,
            state: Reachability::Unchecked,
            peers: 0,
            elapsed_ms: None,
            next_at_ms: None,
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

/// 首次引入站点的来源。来源用于展示和恢复，不能代替网络授权。
#[derive(Clone, Copy, Debug, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub(crate) enum TrackerSource {
    Magnet,
    Torrent,
    Manual,
}

/// 任务内只保留一份站点配置。协议、主机、端口均可从 URL 读取。
#[derive(Clone, Serialize, Deserialize)]
pub(crate) struct TrackerSite {
    /// 含查询参数的完整地址，仅限内核内部使用。
    pub url: Arc<Url>,
    /// 首次登记地址的来源，追加同名站点不会覆盖。
    pub source: TrackerSource,
    /// 从 1 开始的种子分层，磁链和手动追加站点没有层级。
    pub tier: Option<usize>,
}

impl TrackerSite {
    pub fn magnet(url: Url) -> Self {
        Self {
            url: Arc::new(url),
            source: TrackerSource::Magnet,
            tier: None,
        }
    }

    pub fn torrent(url: Url, tier: usize) -> Self {
        Self {
            url: Arc::new(url),
            source: TrackerSource::Torrent,
            tier: Some(tier),
        }
    }

    pub fn manual(url: Url) -> Self {
        Self {
            url: Arc::new(url),
            source: TrackerSource::Manual,
            tier: None,
        }
    }
}

/// 地址和来源在 JSON 中与 announces 同级，混合种子只存一次 URL。
#[derive(Serialize, Deserialize)]
pub(super) struct Tracker {
    #[serde(flatten)]
    pub site: TrackerSite,
    /// 仅包含已启用版本，按 V1、V2 排列。
    pub announces: Vec<TrackerAnnounce>,
}

#[derive(Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub(super) struct BtResume {
    /// 完成后是否继续周期通告，与是否上传分开配置。
    pub announce_after_complete: bool,
    /// 站点顺序决定运行时编号，历史记录仍按完整地址匹配。
    pub trackers: Vec<Tracker>,
    /// 对端按地址合并，各版本独立退避。旧快照没有 Peer 历史。
    #[serde(default)]
    pub peers: Vec<PeerEndpoint>,
}

/// v7 只存原始地址的摘要。首次重新挂接任务后才有原始 URL 可以补齐快照。
#[derive(Deserialize)]
#[serde(deny_unknown_fields)]
pub(super) struct LegacyResume {
    additions: Vec<String>,
    announce: bool,
    sites: Vec<LegacyTracker>,
}

#[derive(Deserialize)]
struct LegacyTracker {
    key: [u8; 32],
    v1: Option<TrackerAnnounce>,
    v2: Option<TrackerAnnounce>,
}

impl LegacyTracker {
    fn announces(self) -> Vec<TrackerAnnounce> {
        [
            self.v1.map(|a| TrackerAnnounce {
                swarm: Swarm::V1,
                ..a
            }),
            self.v2.map(|a| TrackerAnnounce {
                swarm: Swarm::V2,
                ..a
            }),
        ]
        .into_iter()
        .flatten()
        .collect()
    }
}

/// 新写入统一使用 BtResume。旧快照在只读查询时无需重新授权，也不写回数据库。
pub(super) enum SavedResume {
    Current(BtResume),
    V7(LegacyResume),
}

pub(crate) async fn saved_peers(
    handle: &EngineHandle,
    id: TaskId,
) -> Result<Vec<PeerStatus>, Error> {
    #[derive(Deserialize)]
    struct SavedPeers {
        peers: Vec<PeerEndpoint>,
    }
    let bytes = handle.task_resume(id, None).await?;
    Ok(bytes
        .as_deref()
        .and_then(|data| serde_json::from_slice::<SavedPeers>(data).ok())
        .map(|data| PeerStatus::saved(data.peers))
        .unwrap_or_default())
}

impl SavedResume {
    pub fn decode(bytes: &[u8]) -> Option<Self> {
        serde_json::from_slice(bytes)
            .map(Self::Current)
            .or_else(|_| serde_json::from_slice(bytes).map(Self::V7))
            .ok()
    }

    /// 站点查询不需要解码对端历史，恢复驱动仍使用完整 decode。
    pub async fn read_trackers(handle: &EngineHandle, id: TaskId) -> Result<Option<Self>, Error> {
        #[derive(Deserialize)]
        struct Sites {
            trackers: Vec<Tracker>,
            announce_after_complete: bool,
        }
        let bytes = handle.task_resume(id, None).await?;
        Ok(bytes.as_deref().and_then(|data| {
            serde_json::from_slice::<Sites>(data)
                .map(|sites| {
                    Self::Current(BtResume {
                        trackers: sites.trackers,
                        announce_after_complete: sites.announce_after_complete,
                        peers: Vec::new(),
                    })
                })
                .or_else(|_| serde_json::from_slice(data).map(Self::V7))
                .ok()
        }))
    }

    /// 旧版按完整 URL 的摘要关联历史，不能用顺序猜测换过地址的站点。
    pub fn into_current(self, original: &[TrackerSite]) -> BtResume {
        use sha2::{Digest, Sha256};
        let old = match self {
            Self::Current(data) => return data,
            Self::V7(old) => old,
        };
        let mut history: HashMap<_, _> = old
            .sites
            .into_iter()
            .take(MAX_TRACKERS)
            .map(|site| (site.key, site))
            .collect();
        let manual = old
            .additions
            .iter()
            .take(MAX_TRACKERS)
            .filter_map(|raw| tracker::parse_url(raw).filter(tracker::valid))
            .map(TrackerSite::manual);
        let mut seen = std::collections::HashSet::new();
        let trackers = original
            .iter()
            .cloned()
            .chain(manual)
            .filter(|site| seen.insert(site.url.clone()))
            .take(MAX_TRACKERS)
            .map(|site| {
                let key: [u8; 32] = Sha256::digest(site.url.as_str()).into();
                let announces = history
                    .remove(&key)
                    .map(LegacyTracker::announces)
                    .unwrap_or_default();
                Tracker { site, announces }
            })
            .collect();
        BtResume {
            announce_after_complete: old.announce,
            trackers,
            peers: Vec::new(),
        }
    }

    /// 与在线查询保持相同顺序。编号根据当前列表生成，重启后没有在途请求。
    pub fn statuses(self) -> Vec<TrackerStatus> {
        let mut rows = Vec::new();
        let mut append = |(i, announces): (usize, Vec<TrackerAnnounce>)| {
            for announce in announces.into_iter().take(2) {
                rows.push(TrackerStatus {
                    index: i + 1,
                    in_flight: false,
                    announce,
                });
            }
        };
        match self {
            Self::Current(data) => data
                .trackers
                .into_iter()
                .take(MAX_TRACKERS)
                .map(|site| site.announces)
                .enumerate()
                .for_each(&mut append),
            Self::V7(data) => data
                .sites
                .into_iter()
                .take(MAX_TRACKERS)
                .map(LegacyTracker::announces)
                .enumerate()
                .for_each(&mut append),
        }
        rows.sort_by_key(|row| (row.swarm, row.index));
        rows
    }
}
