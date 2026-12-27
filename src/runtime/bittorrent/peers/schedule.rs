//! 只在到期的候选中选择下一次拨号。调度优先级不会改变来源授权、退避和共享网络额度。
use super::{Instant, Key};
use std::collections::{BTreeSet, HashMap};

/// 每轮按此顺序各取一个已就绪的地址。没有竞争时，同一类可连续取得所有空闲名额。
#[derive(Clone, Copy, Debug, Eq, Ord, PartialEq, PartialOrd)]
pub(super) enum Priority {
    Invited,
    Ordinary,
}

impl Priority {
    pub(super) fn from_invitation(invited: bool) -> Self {
        if invited {
            Self::Invited
        } else {
            Self::Ordinary
        }
    }
}

/// 同一类按最早可拨时间及地址排序，避免同一批候选受到哈希表随机顺序的影响。
#[derive(Clone, Copy, Debug, Eq, Ord, PartialEq, PartialOrd)]
pub(super) struct Entry {
    pub at: Instant,
    pub key: Key,
    pub priority: Priority,
}

#[derive(Default)]
pub(super) struct Schedule {
    queues: [[BTreeSet<Entry>; 2]; 2],
    // 每个优先级独立轮换地址族，首次仍按原有排序选择。
    prefer: [Option<usize>; 2],
    /// 一轮跨越多次 fill。网络每次只放行一条时，持续引荐也不能饿死普通候选。
    served: [bool; 2],
}

impl Schedule {
    /// Tracker、DHT、PEX 和显式地址共用直连排队时间。切换到邀请或退回直连时按各自的期限重新排队。
    /// 重复通告不重复入队，候选消失或已在拨号时从队列删除。
    pub(super) fn refresh(&mut self, entries: impl Iterator<Item = Entry>) {
        let mut pending: HashMap<_, _> = entries.map(|e| (e.key, e)).collect();
        for queue in self.queues.iter_mut().flatten() {
            queue.retain(|old| {
                let Some(next) = pending.get(&old.key) else {
                    return false;
                };
                if old.priority != next.priority {
                    return false;
                }
                pending.remove(&old.key);
                true
            });
        }
        for entry in pending.into_values() {
            self.insert(entry);
        }
    }

    pub(super) fn insert(&mut self, entry: Entry) {
        self.queues[entry.priority as usize][usize::from(entry.key.1.is_ipv6())].insert(entry);
    }

    /// 只检查各队首。全部未到期时按最早截止时间唤醒，不能因等待协调而阻塞其他地址。
    pub(super) fn first(&self, now: Instant) -> Option<Entry> {
        let heads = self.queues.iter().enumerate().filter_map(|(i, pair)| {
            self.prefer[i]
                .and_then(|family| pair[family].first().filter(|e| e.at <= now))
                .or_else(|| pair.iter().filter_map(BTreeSet::first).min())
                .copied()
        });
        // min_by_key 保留相同权重的第一项。未服务的队列排在前面，同轮按枚举顺序选择。
        heads
            .clone()
            .filter(|e| e.at <= now)
            .min_by_key(|e| self.served[e.priority as usize])
            .or_else(|| heads.min())
    }

    pub(super) fn discard(&mut self, entry: Entry) {
        self.queues[entry.priority as usize][usize::from(entry.key.1.is_ipv6())].remove(&entry);
    }

    /// 只有提交拨号后才计入本轮。查询容量和丢弃过期候选都不占用机会。
    pub(super) fn dispatch(&mut self, entry: Entry, now: Instant) {
        self.discard(entry);
        let i = entry.priority as usize;
        self.prefer[i] = Some(usize::from(entry.key.1.is_ipv4()));
        if !self.queues.iter().enumerate().any(|(j, q)| {
            j != i
                && q.iter()
                    .any(|family| family.first().is_some_and(|e| e.at <= now))
        }) {
            // 独占空闲名额时不预先消耗下一轮的机会。
            self.served.fill(false);
            return;
        }
        if self.served[i] {
            self.served.fill(false);
        }
        self.served[i] = true;
    }
}

#[cfg(test)]
mod tests {
    use super::{Priority::*, *};
    use crate::bt::Swarm;
    use std::time::Duration;

    fn entry(port: u16, at: Instant, priority: Priority) -> Entry {
        Entry {
            key: (Swarm::V1, ([127, 0, 0, 1], port).into()),
            at,
            priority,
        }
    }

    fn take(queue: &mut Schedule, now: Instant) -> Entry {
        let e = queue.first(now).unwrap();
        assert!(e.at <= now);
        queue.dispatch(e, now);
        e
    }

    #[test]
    fn families_alternate_only_when_ready_and_authorized() {
        let mut q = Schedule::default();
        let now = Instant::now();
        let later = now + Duration::from_secs(3);
        let mut v6 = entry(4, now, Ordinary);
        v6.key.1 = "[::1]:4".parse().unwrap();
        let mut delayed = v6;
        delayed.key.1.set_port(5);
        delayed.at = later;
        for item in [
            entry(1, now, Ordinary),
            entry(2, now, Ordinary),
            entry(3, now, Ordinary),
            v6,
            delayed,
        ] {
            q.insert(item);
        }
        assert_eq!(take(&mut q, now).key.1.port(), 1);
        assert_eq!(take(&mut q, now), v6);
        assert_eq!(take(&mut q, now).key.1.port(), 2);
        assert_eq!(take(&mut q, now).key.1.port(), 3);
        assert_eq!(q.first(now), Some(delayed));
        assert_eq!(take(&mut q, later), delayed);
    }

    #[test]
    fn rediscovery_preserves_original_order_without_duplicates() {
        let mut queue = Schedule::default();
        let start = Instant::now();
        let now = start + Duration::from_secs(47);
        let first = entry(1, start, Ordinary);
        let target = entry(2, start, Ordinary);
        queue.refresh([first, target].into_iter());
        let rediscovered = entry(2, now, Ordinary);
        for _ in 0..2 {
            queue.refresh([first, rediscovered].into_iter());
        }
        assert_eq!(take(&mut queue, now), first);
        assert_eq!(take(&mut queue, now), target);
        assert_eq!(queue.first(now), None);
    }

    #[test]
    fn repeated_batches_and_single_free_slot_do_not_starve_ordinary_candidates() {
        let mut queue = Schedule::default();
        let now = Instant::now();
        queue.insert(entry(1, now, Ordinary));
        take(&mut queue, now);
        let mut batch = Vec::new();
        for i in 2..6 {
            batch.push(entry(i, now, Ordinary));
            batch.push(entry(i + 20, now, Invited));
        }
        for priority in [Invited, Ordinary].into_iter().cycle().take(8) {
            // 每次只放行一条，期间刷新完整候选快照。只查询不应提前消耗优先级。
            queue.refresh(batch.iter().rev().copied());
            let first = queue.first(now).unwrap();
            assert_eq!(first.priority, priority);
            assert_eq!(take(&mut queue, now), first);
            batch.retain(|e| e.key != first.key);
        }
        assert_eq!(queue.first(now), None);
    }

    #[test]
    fn invitation_withdrawal_restores_the_original_direct_deadline() {
        let mut queue = Schedule::default();
        let now = Instant::now();
        let direct = entry(1, now + Duration::from_secs(15), Ordinary);
        let invite = entry(1, now, Invited);
        queue.insert(direct);
        queue.refresh([invite].into_iter());
        assert_eq!(queue.first(now), Some(invite));
        // 未取得连接名额前撤销邀请，保留普通地址的原退避时间。
        queue.refresh([direct].into_iter());
        assert_eq!(queue.first(now), Some(direct));
        assert_eq!(take(&mut queue, direct.at), direct);
        assert_eq!(queue.first(direct.at), None);
    }

    #[test]
    fn pex_and_invitation_respect_retry_deadlines_and_wake_at_earliest_due_time() {
        let mut queue = Schedule::default();
        let now = Instant::now();
        let later = now + Duration::from_secs(30);
        let early = now + Duration::from_secs(5);
        let ordinary = entry(1, early, Ordinary);
        let retry = entry(2, later, Priority::from_invitation(false));
        assert_eq!(retry.priority, Ordinary);
        queue.refresh([ordinary, retry].into_iter());
        let invite = entry(2, later, Priority::from_invitation(true));
        assert_eq!(invite.priority, Invited);
        queue.refresh([ordinary, invite, entry(3, now, Ordinary)].into_iter());
        assert_eq!(take(&mut queue, now).key, entry(3, now, Ordinary).key);
        assert_eq!(queue.first(now), Some(ordinary));
        assert_eq!(take(&mut queue, early), ordinary);
        assert_eq!(queue.first(early), Some(invite));
        assert_eq!(take(&mut queue, later), invite);
    }

    #[test]
    fn withdrawn_pex_keeps_tracker_candidate_and_drops_orphaned_addresses() {
        let mut queue = Schedule::default();
        let start = Instant::now();
        let now = start + Duration::from_secs(2);
        let mut other_swarm = entry(1, start, Ordinary);
        other_swarm.key.0 = Swarm::V2;
        queue.refresh(
            [
                entry(1, start, Ordinary),
                entry(2, start, Ordinary),
                other_swarm,
            ]
            .into_iter(),
        );
        queue.refresh([entry(1, now, Ordinary), other_swarm].into_iter());
        assert_eq!(take(&mut queue, now), entry(1, start, Ordinary));
        assert_eq!(take(&mut queue, now), other_swarm);
        assert_eq!(queue.first(now), None);
    }
}
