//! 只在到期的候选中选择下一次拨号。调度优先级不会改变来源授权、退避和共享网络额度。
use super::{Instant, Key};
use std::collections::{BTreeSet, HashMap};

/// 同一类按最早可拨时间及地址排序，避免同一批候选受到哈希表随机顺序的影响。
#[derive(Clone, Copy, Debug, Eq, Ord, PartialEq, PartialOrd)]
pub(super) struct Entry {
    pub at: Instant,
    pub key: Key,
    pub ipv6: bool,
    pub new_pex: bool,
}

#[derive(Default)]
pub(super) struct Schedule {
    queues: [BTreeSet<Entry>; 2],
    prefer: Option<usize>,
}

impl Schedule {
    /// 同一地址重复出现时保留原排队时间。
    pub(super) fn refresh(&mut self, entries: impl Iterator<Item = Entry>) {
        let mut pending: HashMap<_, _> = entries.map(|e| (e.key, e)).collect();
        for queue in &mut self.queues {
            queue.retain(|old| pending.remove(&old.key).is_some());
        }
        for entry in pending.into_values() {
            self.insert(entry);
        }
    }

    pub(super) fn insert(&mut self, entry: Entry) {
        self.queues[usize::from(entry.ipv6)].insert(entry);
    }

    /// 在到期的 IPv4 和 IPv6 候选间交替选择。
    pub(super) fn first(&self, now: Instant) -> Option<Entry> {
        self.prefer
            .and_then(|i| self.queues[i].first().filter(|e| e.at <= now))
            .or_else(|| self.queues.iter().filter_map(BTreeSet::first).min())
            .copied()
    }

    pub(super) fn discard(&mut self, entry: Entry) {
        self.queues[usize::from(entry.ipv6)].remove(&entry);
    }

    /// 只有提交拨号后才计入本轮。查询容量和丢弃过期候选都不占用机会。
    pub(super) fn dispatch(&mut self, entry: Entry) {
        self.discard(entry);
        self.prefer = Some(usize::from(!entry.ipv6));
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    use std::time::Duration;

    fn entry(port: u16, at: Instant) -> Entry {
        Entry {
            key: port.into(),
            ipv6: false,
            new_pex: false,
            at,
        }
    }

    fn take(queue: &mut Schedule, now: Instant) -> Entry {
        let e = queue.first(now).unwrap();
        assert!(e.at <= now);
        queue.dispatch(e);
        e
    }

    #[test]
    fn families_alternate_only_when_ready_and_authorized() {
        let mut q = Schedule::default();
        let now = Instant::now();
        let later = now + Duration::from_secs(3);
        let mut v6 = entry(4, now);
        v6.ipv6 = true;
        let mut delayed = v6;
        delayed.key = 5;
        delayed.at = later;
        for item in [entry(1, now), entry(2, now), entry(3, now), v6, delayed] {
            q.insert(item);
        }
        assert_eq!(take(&mut q, now).key, 1);
        assert_eq!(take(&mut q, now), v6);
        assert_eq!(take(&mut q, now).key, 2);
        assert_eq!(take(&mut q, now).key, 3);
        assert_eq!(q.first(now), Some(delayed));
        assert_eq!(take(&mut q, later), delayed);
    }

    #[test]
    fn rediscovery_preserves_original_order_without_duplicates() {
        let mut queue = Schedule::default();
        let start = Instant::now();
        let now = start + Duration::from_secs(47);
        let first = entry(1, start);
        let target = entry(2, start);
        queue.refresh([first, target].into_iter());
        let rediscovered = entry(2, now);
        for _ in 0..2 {
            queue.refresh([first, rediscovered].into_iter());
        }
        assert_eq!(take(&mut queue, now), first);
        assert_eq!(take(&mut queue, now), target);
        assert_eq!(queue.first(now), None);
    }

    #[test]
    fn withdrawn_pex_keeps_tracker_candidate_and_drops_orphaned_addresses() {
        let mut queue = Schedule::default();
        let start = Instant::now();
        let now = start + Duration::from_secs(2);
        let retained = entry(3, start);
        queue.refresh([entry(1, start), entry(2, start), retained].into_iter());
        queue.refresh([entry(1, now), retained].into_iter());
        assert_eq!(take(&mut queue, now), entry(1, start));
        assert_eq!(take(&mut queue, now), retained);
        assert_eq!(queue.first(now), None);
    }
}
