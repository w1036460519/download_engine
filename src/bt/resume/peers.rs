//! 同一个地址在 v1、v2 下有不同的连接历史。历史只参与排序和退避，不能提供拨号授权。
use super::{Swarm, wall_ms};
use crate::{
    backoff::{BT_TRANSPORT, BT_VALIDATION},
    bt::discovery::{Activity, Source},
    network::address_ok,
};
use serde::{Deserialize, Serialize};
use std::{
    cmp::Reverse,
    collections::{BTreeMap, HashMap},
    net::SocketAddr,
    sync::{Weak, atomic::Ordering},
    time::Duration,
};
use tokio::time::Instant;

/// 同时受运行时单任务候选上限约束。无论宿主上限多大，落库最多保留这么多条版本记录。
const MAX_HISTORY: usize = 512;
pub(crate) type PeerKey = (Swarm, SocketAddr);

/// 各来源可同时命中同一个地址。来源标签没有时限、连接标识和引荐信息。
#[derive(Default, Clone, Copy, Serialize, Deserialize)]
struct Sources {
    explicit: bool,
    tracker: bool,
    dht: bool,
    pex: bool,
}

#[derive(Default, Clone, Copy, Serialize, Deserialize)]
pub(crate) struct PeerStats {
    sources: Sources,
    /// 最近一次调度拨号的时间。排队中和从未调度的候选为空。
    pub last_attempt_at_ms: Option<u64>,
    /// 已经交付有效元数据或校验片的连接数，每条连接只计一次。
    pub successes: u64,
    /// 仅累计远端错误，不包含本地暂停、限流和名额不足。
    pub failures: u64,
    /// 远端错误的冷却截止时间。运行时的本地容量限制不跨进程保留。
    pub next_at_ms: Option<u64>,
}

/// 协议快照只写入统计值，运行时的 Instant 和一次性邀请机会没有序列化入口。
#[derive(Serialize, Deserialize)]
struct History {
    swarm: Swarm,
    #[serde(flatten)]
    stats: PeerStats,
    transport_failures: u8,
    validation_failures: u8,
}

#[derive(Serialize, Deserialize)]
pub(in crate::bt) struct PeerEndpoint {
    endpoint: SocketAddr,
    history: Vec<History>,
}

#[derive(Default, Clone, Copy)]
pub(crate) struct Retry {
    /// 依次为连续传输失败和校验失败，与 peer.retry 日志顺序一致。
    pub failures: [u8; 2],
    pub stats: PeerStats,
    pub until: Option<Instant>,
    /// 普通拨号失败时可以响应一次新的 CONNECT。重启不能重放。
    pub direct_backoff: bool,
}

impl Retry {
    pub fn observe(&mut self, origins: impl Iterator<Item = Source>) {
        for origin in origins {
            let tag = match origin {
                Source::Explicit(_) => &mut self.stats.sources.explicit,
                Source::Tracker(_) => &mut self.stats.sources.tracker,
                Source::Dht(_) => &mut self.stats.sources.dht,
                Source::Pex => &mut self.stats.sources.pex,
            };
            *tag = true;
        }
    }
}

/// 调度器和任务恢复快照共用这一份记录。候选、授权和在途连接始终留在当前发现会话。
#[derive(Default)]
pub(crate) struct PeerPool {
    pub retry: HashMap<PeerKey, Retry>,
    // 仅供本机查询，不持有连接、不写入恢复记录。
    pub active: HashMap<PeerKey, Weak<Activity>>,
    /// 本轮已提供有效元数据的地址在首次正文拨号时优先。
    pub preferred: Option<PeerKey>,
    /// 仅在到期通告因本地容量被推迟时，给其下一次重试留一个短窗口。不持有网络许可。
    pub tracker_retry_until: Option<Instant>,
}

#[derive(Serialize)]
pub(crate) struct PeerStatus {
    endpoint: SocketAddr,
    swarm: Swarm,
    state: &'static str,
    #[serde(flatten)]
    stats: PeerStats,
    transport_failures: u8,
    validation_failures: u8,
}

impl History {
    fn bounded_stats(&self, wall: u64) -> PeerStats {
        let mut stats = self.stats;
        if let Some(at) = stats.next_at_ms.as_mut() {
            let ceiling = BT_TRANSPORT
                .delay(self.transport_failures)
                .max(BT_VALIDATION.delay(self.validation_failures));
            *at = (*at).min(wall.saturating_add(ceiling.as_millis() as u64));
        }
        stats
    }
}

impl PeerStatus {
    fn sort(rows: &mut [Self]) {
        rows.sort_unstable_by_key(|r| {
            (
                match r.state {
                    "connected" => 0,
                    "connecting" => 1,
                    "discovered" => 2,
                    "idle" => 3,
                    _ => 4,
                },
                r.endpoint,
                r.swarm,
            )
        });
    }

    /// 只读历史直接生成展示行，不创建拨号池、活动连接或重试计时器。
    pub(super) fn saved(endpoints: Vec<PeerEndpoint>) -> Vec<Self> {
        let now = wall_ms();
        let mut rows = Vec::new();
        for peer in endpoints.into_iter().take(MAX_HISTORY) {
            if !address_ok(peer.endpoint) {
                continue;
            }
            for row in peer.history.into_iter().take(2) {
                let mut stats = row.bounded_stats(now);
                stats.next_at_ms = stats.next_at_ms.filter(|&at| at > now);
                let state = if stats.next_at_ms.is_some() {
                    "backoff"
                } else if stats.last_attempt_at_ms.is_some() {
                    "idle"
                } else {
                    "discovered"
                };
                rows.push(Self {
                    endpoint: peer.endpoint,
                    swarm: row.swarm,
                    stats,
                    state,
                    transport_failures: row.transport_failures,
                    validation_failures: row.validation_failures,
                });
                if rows.len() == MAX_HISTORY {
                    break;
                }
            }
            if rows.len() == MAX_HISTORY {
                break;
            }
        }
        Self::sort(&mut rows);
        rows
    }
}

impl PeerPool {
    pub fn statuses(&self) -> Vec<PeerStatus> {
        let now = wall_ms();
        let mut rows: Vec<_> = self
            .retry
            .iter()
            .map(|(&(swarm, endpoint), retry)| {
                let activity = self.active.get(&(swarm, endpoint)).and_then(Weak::upgrade);
                let mut stats = retry.stats;
                stats.next_at_ms = stats.next_at_ms.filter(|&t| t > now && activity.is_none());
                let state = match activity {
                    Some(a) if a.connected.load(Ordering::Relaxed) => "connected",
                    Some(_) => "connecting",
                    None if stats.next_at_ms.is_some() => "backoff",
                    None if stats.last_attempt_at_ms.is_some() => "idle",
                    None => "discovered",
                };
                PeerStatus {
                    endpoint,
                    swarm,
                    state,
                    stats,
                    transport_failures: retry.failures[0],
                    validation_failures: retry.failures[1],
                }
            })
            .collect();
        PeerStatus::sort(&mut rows);
        rows
    }

    /// 保留最近调度的记录。以地址和版本打破并列，避免 HashMap 随机遍历引起重复写库。
    fn recent(&self) -> Vec<PeerKey> {
        let mut keys: Vec<_> = self.retry.keys().copied().collect();
        keys.sort_unstable_by_key(|key| (Reverse(self.retry[key].stats.last_attempt_at_ms), *key));
        keys
    }

    pub fn trim(&mut self, limit: usize) {
        if self.retry.len() > limit {
            for key in self.recent().into_iter().skip(limit) {
                self.retry.remove(&key);
            }
        }
    }

    pub(in crate::bt) fn snapshot(&self) -> Vec<PeerEndpoint> {
        let mut sites = BTreeMap::new();
        for key @ (swarm, address) in self.recent().into_iter().take(MAX_HISTORY) {
            let record = self.retry[&key];
            sites.entry(address).or_insert_with(Vec::new).push(History {
                swarm,
                stats: record.stats,
                transport_failures: record.failures[0],
                validation_failures: record.failures[1],
            });
        }
        sites
            .into_iter()
            .map(|(endpoint, mut history)| {
                history.sort_unstable_by_key(|row| row.swarm);
                PeerEndpoint { endpoint, history }
            })
            .collect()
    }

    /// 只恢复当前任务声明的版本。系统时间回拨时，等待时间不能超过本次失败应有的退避。
    pub(in crate::bt) fn restore(endpoints: Vec<PeerEndpoint>, swarms: [bool; 2]) -> Self {
        let mut pool = Self::default();
        let now = Instant::now();
        let wall = wall_ms();
        for peer in endpoints.into_iter().take(MAX_HISTORY) {
            if !address_ok(peer.endpoint) {
                continue;
            }
            for row in peer.history.into_iter().take(2) {
                if !swarms[usize::from(row.swarm == Swarm::V2)] {
                    continue;
                }
                let stats = row.bounded_stats(wall);
                let until = stats
                    .next_at_ms
                    .map(|at| now + Duration::from_millis(at.saturating_sub(wall)));
                pool.retry.insert(
                    (row.swarm, peer.endpoint),
                    Retry {
                        failures: [row.transport_failures, row.validation_failures],
                        stats,
                        until,
                        direct_backoff: false,
                    },
                );
                if pool.retry.len() == MAX_HISTORY {
                    return pool;
                }
            }
        }
        pool
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn hybrid_history_is_grouped_without_replaying_runtime_authority() {
        let address: SocketAddr = "[::1]:6881".parse().unwrap();
        let v1 = (Swarm::V1, address);
        let v2 = (Swarm::V2, address);
        let mut pool = PeerPool {
            preferred: Some(v2),
            ..Default::default()
        };
        let first = pool.retry.entry(v1).or_default();
        first.observe([Source::Explicit(Swarm::V1), Source::Pex].into_iter());
        first.stats.next_at_ms = Some(u64::MAX);
        first.failures = [2, 0];
        first.direct_backoff = true;
        let second = pool.retry.entry(v2).or_default();
        second.observe([Source::Dht(Swarm::V2), Source::Tracker(Swarm::V2)].into_iter());
        second.stats.successes = 7;

        let snapshot = pool.snapshot();
        assert_eq!(snapshot.len(), 1);
        assert_eq!(snapshot[0].history.len(), 2);
        let bytes = serde_json::to_vec(&snapshot).unwrap();
        let restored = |swarms| PeerPool::restore(serde_json::from_slice(&bytes).unwrap(), swarms);
        let before = wall_ms();
        let both = restored([true, true]);
        let rows = PeerStatus::saved(snapshot);
        assert_eq!(rows.len(), 2);
        assert_eq!(rows[0].state, "discovered");
        assert_eq!(rows[0].stats.successes, 7);
        assert_eq!(rows[1].state, "backoff");
        assert_eq!(rows[1].transport_failures, 2);
        let first = both.retry[&v1];
        assert_eq!(first.failures, [2, 0]);
        assert!(first.stats.sources.explicit && first.stats.sources.pex);
        assert!(!first.stats.sources.tracker);
        assert!((before + 20_000..=wall_ms() + 20_000).contains(&first.stats.next_at_ms.unwrap()));
        assert!(!first.direct_backoff && both.preferred.is_none());
        let second = both.retry[&v2];
        assert!(second.stats.sources.tracker && second.stats.sources.dht);
        assert_eq!(second.stats.successes, 7);
        assert!(second.until.is_none());
        assert_eq!(
            restored([true, false]).retry.keys().collect::<Vec<_>>(),
            [&v1]
        );
    }

    #[test]
    fn disk_bound_and_decreased_runtime_limit_keep_recent_history() {
        let mut pool = PeerPool::default();
        for n in 1..=MAX_HISTORY + 2 {
            let key = (Swarm::V1, SocketAddr::from(([127, 0, 0, 1], n as u16)));
            pool.retry.entry(key).or_default().stats.last_attempt_at_ms = Some(n as u64);
        }
        let saved = pool.snapshot();
        assert_eq!(saved.len(), MAX_HISTORY);
        assert_eq!(saved[0].endpoint.port(), 3);
        let mut restored = PeerPool::restore(saved, [true, false]);
        restored.trim(1);
        assert_eq!(restored.retry.len(), 1);
        assert_eq!(
            restored.snapshot()[0].endpoint.port(),
            (MAX_HISTORY + 2) as u16
        );
    }
}
