//! 地址历史只参与排序和退避，不提供拨号授权。
use super::wall_ms;
use crate::{
    backoff::{BT_TRANSPORT, metadata_size_delay},
    network::address_ok,
};
use serde::{Deserialize, Serialize};
use std::{cmp::Reverse, collections::HashMap, net::SocketAddr, time::Duration};
use tokio::time::Instant;

/// 同时受运行时单任务候选上限约束。无论宿主上限多大，落库最多保留这么多条地址记录。
const MAX_HISTORY: usize = 512;
pub(crate) type PeerKey = SocketAddr;

#[derive(Default, Clone, Copy, Serialize, Deserialize)]
pub(crate) struct PeerTiming {
    /// 最近一次调度拨号的时间。排队中和从未调度的候选为空。
    pub last_attempt_at_ms: Option<u64>,
    /// 远端错误的冷却截止时间。运行时的本地容量限制不跨进程保留。
    pub next_at_ms: Option<u64>,
}

/// 协议快照只写入调度所需的时间和失败次数，运行时的 Instant 和一次性邀请机会没有序列化入口。
#[derive(Serialize, Deserialize)]
struct History {
    #[serde(flatten)]
    timing: PeerTiming,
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
    pub timeout: crate::bt::adaptive::AdaptiveTimeout,
    /// 依次为连续传输失败和校验失败，与 peer.retry 日志顺序一致。
    pub failures: [u8; 2],
    pub timing: PeerTiming,
    pub until: Option<Instant>,
    /// 普通拨号失败时可以响应一次新的 CONNECT。重启不能重放。
    pub direct_backoff: bool,
}

/// 调度器和任务恢复快照共用这一份记录。候选、授权和在途连接始终留在当前发现会话。
#[derive(Default)]
pub(crate) struct PeerPool {
    pub retry: HashMap<PeerKey, Retry>,
    /// 本轮已提供有效元数据的地址在首次正文拨号时优先。
    pub preferred: Option<PeerKey>,
    /// 仅在到期通告因本地容量被推迟时，给其下一次重试留一个短窗口。不持有网络许可。
    pub tracker_retry_until: Option<Instant>,
}

impl History {
    fn bounded_timing(&self, wall: u64) -> PeerTiming {
        let mut timing = self.timing;
        if let Some(at) = timing.next_at_ms.as_mut() {
            // 校验计数同时覆盖线性协议错误和指数退避的大小错误。保留已保存的实际截止时间。
            let ceiling = BT_TRANSPORT
                .delay(self.transport_failures)
                .max(metadata_size_delay(self.validation_failures));
            *at = (*at).min(wall.saturating_add(ceiling.as_millis() as u64));
        }
        timing
    }
}

impl PeerPool {
    /// 保留最近调度的记录。以地址打破并列，避免 HashMap 随机遍历引起重复写库。
    fn recent(&self) -> Vec<PeerKey> {
        let mut keys: Vec<_> = self.retry.keys().copied().collect();
        keys.sort_unstable_by_key(|key| (Reverse(self.retry[key].timing.last_attempt_at_ms), *key));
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
        let mut sites: Vec<_> = self
            .recent()
            .into_iter()
            .take(MAX_HISTORY)
            .map(|endpoint| {
                let record = self.retry[&endpoint];
                PeerEndpoint {
                    endpoint,
                    history: vec![History {
                        timing: record.timing,
                        transport_failures: record.failures[0],
                        validation_failures: record.failures[1],
                    }],
                }
            })
            .collect();
        sites.sort_unstable_by_key(|p| p.endpoint);
        sites
    }
    pub(in crate::bt) fn restore(endpoints: Vec<PeerEndpoint>) -> Self {
        let mut pool = Self::default();
        let now = Instant::now();
        let wall = wall_ms();
        for peer in endpoints.into_iter().take(MAX_HISTORY) {
            if !address_ok(peer.endpoint) {
                continue;
            }
            if let Some(row) = peer
                .history
                .into_iter()
                .max_by_key(|r| r.timing.last_attempt_at_ms)
            {
                let timing = row.bounded_timing(wall);
                let until = timing
                    .next_at_ms
                    .map(|at| now + Duration::from_millis(at.saturating_sub(wall)));
                pool.retry.insert(
                    peer.endpoint,
                    Retry {
                        timeout: Default::default(),
                        failures: [row.transport_failures, row.validation_failures],
                        timing,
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
    fn restore_keeps_the_remaining_size_backoff_without_restarting_it() {
        let mut row = History {
            timing: PeerTiming {
                next_at_ms: Some(240_000),
                ..Default::default()
            },
            transport_failures: 0,
            validation_failures: 3,
        };
        assert_eq!(row.bounded_timing(10_000).next_at_ms, Some(240_000));
        row.timing.next_at_ms = Some(u64::MAX);
        assert_eq!(row.bounded_timing(10_000).next_at_ms, Some(250_000));
    }

    #[test]
    fn old_display_fields_are_ignored_when_restoring() {
        for n in [0, 9] {
            let row: PeerTiming = serde_json::from_value(serde_json::json!({
                "sources": {"explicit":false,"tracker":true,"dht":false,"pex":false},
                "successes":n,"failures":5
            }))
            .unwrap();
            assert!(row.next_at_ms.is_none());
            let data = serde_json::to_value(row).unwrap();
            assert!(data.get("successes").is_none() && data.get("failures").is_none());
            assert!(data.get("delivered").is_none() && data.get("sources").is_none());
        }
    }

    #[test]
    fn address_history_does_not_replay_runtime_authority() {
        let address: SocketAddr = "[::1]:6881".parse().unwrap();
        let mut pool = PeerPool {
            preferred: Some(address),
            ..Default::default()
        };
        let first = pool.retry.entry(address).or_default();
        first.timing.next_at_ms = Some(u64::MAX);
        first.failures = [2, 0];
        first.direct_backoff = true;
        first.timeout.success(std::time::Duration::from_secs(3));
        first.timeout.timed_out();
        let bytes = serde_json::to_vec(&pool.snapshot()).unwrap();
        let before = wall_ms();
        let both = PeerPool::restore(serde_json::from_slice(&bytes).unwrap());
        let first = both.retry[&address];
        assert_eq!(first.failures, [2, 0]);
        assert_eq!(first.timeout, Default::default());
        assert!((before + 20_000..=wall_ms() + 20_000).contains(&first.timing.next_at_ms.unwrap()));
        assert!(!first.direct_backoff && both.preferred.is_none());
    }

    #[test]
    fn disk_bound_and_decreased_runtime_limit_keep_recent_history() {
        let mut pool = PeerPool::default();
        for n in 1..=MAX_HISTORY + 2 {
            let key = SocketAddr::from(([127, 0, 0, 1], n as u16));
            pool.retry.entry(key).or_default().timing.last_attempt_at_ms = Some(n as u64);
        }
        let saved = pool.snapshot();
        assert_eq!(saved.len(), MAX_HISTORY);
        assert_eq!(saved[0].endpoint.port(), 3);
        let mut restored = PeerPool::restore(saved);
        restored.trim(1);
        assert_eq!(restored.retry.len(), 1);
        assert_eq!(
            restored.snapshot()[0].endpoint.port(),
            (MAX_HISTORY + 2) as u16
        );
    }
}
