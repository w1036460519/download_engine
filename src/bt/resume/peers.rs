//! 地址可恢复，调度时钟和耗时样本只属于当前运行期。
use crate::{bt::adaptive::PeerTiming, network::address_ok};
use serde::{Deserialize, Serialize};
use std::{
    net::SocketAddr,
    sync::{Arc, Mutex},
};
use tokio::time::Instant;

const MAX_ENDPOINTS: usize = 512;
pub(crate) type PeerId = u32;

#[derive(Serialize, Deserialize)]
pub(in crate::bt) struct PeerEndpoint {
    endpoint: SocketAddr,
}

pub(crate) struct PeerRuntime {
    pub id: PeerId,
    pub addr: SocketAddr,
    pub timing: Mutex<PeerTiming>,
}
impl PeerRuntime {
    pub fn new(id: PeerId, addr: SocketAddr) -> Arc<Self> {
        Arc::new(Self {
            id,
            addr,
            timing: Default::default(),
        })
    }
    pub fn next(&self) -> Option<Instant> {
        self.timing.lock().unwrap().next(false)
    }
}

#[derive(Default)]
pub(crate) struct PeerPool {
    pub peers: Vec<Arc<PeerRuntime>>,
    next_id: PeerId,
    pub preferred: Option<PeerId>,
    pub tracker_retry_until: Option<Instant>,
}
impl PeerPool {
    pub fn get(&self, id: PeerId) -> Option<&Arc<PeerRuntime>> {
        self.peers.iter().find(|p| p.id == id)
    }
    pub fn find(&self, addr: SocketAddr) -> Option<&Arc<PeerRuntime>> {
        self.peers.iter().find(|p| p.addr == addr)
    }
    // 高半区留给独立入站会话。编号不随删除或数组移动而复用。
    pub fn admit(
        &mut self,
        addr: SocketAddr,
        limit: usize,
        active: impl Fn(PeerId) -> bool,
    ) -> Option<(PeerId, Option<PeerId>)> {
        if self.next_id >= i32::MAX as u32 || self.find(addr).is_some() {
            return None;
        }
        let removed = if self.peers.len() >= limit {
            let (i, _) = self
                .peers
                .iter()
                .enumerate()
                .filter_map(|(i, p)| {
                    if active(p.id) {
                        return None;
                    }
                    let t = *p.timing.lock().unwrap();
                    let count = t.counts()[0];
                    (count > 5).then_some((i, (count, t.next(false))))
                })
                .max_by_key(|x| x.1)?;
            let old = self.peers.swap_remove(i).id;
            if self.preferred == Some(old) {
                self.preferred = None;
            }
            Some(old)
        } else {
            None
        };
        self.next_id += 1;
        self.peers.push(PeerRuntime::new(self.next_id, addr));
        Some((self.next_id, removed))
    }
    pub fn trim(&mut self, limit: usize) {
        self.peers.truncate(limit)
    }
    pub fn reset(&mut self) {
        self.preferred = None;
        self.tracker_retry_until = None;
        for peer in &self.peers {
            *peer.timing.lock().unwrap() = Default::default();
        }
    }
    pub(in crate::bt) fn snapshot(&self) -> Vec<PeerEndpoint> {
        let mut saved: Vec<_> = self
            .peers
            .iter()
            .take(MAX_ENDPOINTS)
            .map(|p| PeerEndpoint { endpoint: p.addr })
            .collect();
        saved.sort_unstable_by_key(|p| p.endpoint);
        saved
    }
    pub(in crate::bt) fn restore(endpoints: Vec<PeerEndpoint>) -> Self {
        let mut pool = Self::default();
        for PeerEndpoint { endpoint } in endpoints.into_iter().take(MAX_ENDPOINTS) {
            if address_ok(endpoint) {
                pool.admit(endpoint, MAX_ENDPOINTS, |_| false);
            }
        }
        pool
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    #[test]
    fn old_peer_history_is_ignored_and_never_replayed() {
        let row = serde_json::json!({"endpoint":"127.0.0.1:6881","history":[{"next_at_ms":u64::MAX,"transport_failures":4}]});
        let pool =
            PeerPool::restore(serde_json::from_value(serde_json::json!([row, row])).unwrap());
        assert_eq!(pool.peers.len(), 1);
        assert_eq!(pool.peers[0].next(), None);
        assert_eq!(
            serde_json::to_value(pool.snapshot()).unwrap(),
            serde_json::json!([{"endpoint":"127.0.0.1:6881"}])
        );
    }
    #[test]
    fn pause_clears_only_runtime_state() {
        let mut pool = PeerPool::default();
        for n in 1..=MAX_ENDPOINTS + 1 {
            pool.peers.push(PeerRuntime::new(
                n as u32,
                ([127, 0, 0, 1], n as u16).into(),
            ));
        }
        assert_eq!(pool.snapshot().len(), MAX_ENDPOINTS);
        pool.trim(1);
        let peer = pool.peers[0].clone();
        peer.timing.lock().unwrap().timeout(Instant::now(), false);
        pool.reset();
        assert_eq!(pool.peers.len(), 1);
        assert_eq!(*peer.timing.lock().unwrap(), PeerTiming::default());
    }

    #[test]
    fn only_six_or_more_connection_timeouts_allow_replacement() {
        use crate::bt::adaptive::Operation;
        let mut pool = PeerPool::default();
        let a = ([127, 0, 0, 1], 1).into();
        let b = ([127, 0, 0, 1], 2).into();
        let (id, _) = pool.admit(a, 1, |_| false).unwrap();
        let now = Instant::now();
        let timeout = |p: &PeerPool, connecting| {
            p.get(id)
                .unwrap()
                .timing
                .lock()
                .unwrap()
                .timeout(now, connecting)
        };
        // 同一时刻模拟两个阶段的失败，较短的连接退避不能覆盖第八次请求的 70 秒。
        for _ in 0..8 {
            timeout(&pool, false);
        }
        for _ in 0..5 {
            timeout(&pool, true);
        }
        assert!(pool.admit(b, 1, |_| false).is_none());
        timeout(&pool, true);
        assert!(pool.admit(b, 1, |k| k == id).is_none());
        assert!(pool.admit(a, 1, |_| false).is_none());
        let t = *pool.get(id).unwrap().timing.lock().unwrap();
        assert_eq!(t.counts()[0], 6);
        assert_eq!(t.budget(Operation::Connect).as_secs(), 12);
        assert_eq!(t.budget(Operation::Handshake).as_secs(), 20);
        assert_eq!(
            t.next(false),
            Some(now + std::time::Duration::from_secs(70))
        );
        pool.get(id).unwrap().timing.lock().unwrap().connected();
        assert!(pool.admit(b, 1, |_| false).is_none());
        for _ in 0..6 {
            timeout(&pool, true);
        }
        pool.preferred = Some(id);
        let (next, old) = pool.admit(b, 1, |_| false).unwrap();
        assert_eq!(old, Some(id));
        assert!(pool.get(id).is_none() && pool.preferred.is_none() && next > id);
    }

    #[test]
    fn replace_highest_timeout_count_then_latest_retry() {
        let mut pool = PeerPool::default();
        let now = Instant::now();
        for (n, count) in [(1, 6), (2, 7), (3, 7)] {
            let (id, _) = pool
                .admit(([127, 0, 0, 1], n).into(), 3, |_| false)
                .unwrap();
            for _ in 0..count {
                pool.get(id)
                    .unwrap()
                    .timing
                    .lock()
                    .unwrap()
                    .timeout(now + std::time::Duration::from_secs(n.into()), true);
            }
        }
        for (n, expected) in [(4, 3), (5, 2)] {
            assert_eq!(
                pool.admit(([127, 0, 0, 1], n).into(), 3, |_| false)
                    .unwrap()
                    .1,
                Some(expected)
            );
        }
    }
}
