//! 128 位 XOR 距离。每个非零距离按最高有效位分桶，不允许未应答的转介覆盖直接验证的节点。
use super::{Addr, Contact, Id};
use std::{collections::VecDeque, time::Duration};
use tokio::time::Instant;

pub(super) const K: usize = 10;
const FRESH: Duration = Duration::from_secs(30 * 60);
const MAX_SUBNET: usize = 10;

pub(super) fn distance(a: Id, b: Id) -> u128 {
    u128::from_be_bytes(a) ^ u128::from_be_bytes(b)
}

fn subnet(a: Addr) -> u32 {
    u32::from(*a.ip()) >> 8
}

struct Entry {
    contact: Contact,
    seen: Instant, // 最近一次确认收到直接应答
    misses: u8,    // 只统计实际发包后的无应答
}

impl Entry {
    fn fresh(&self) -> bool {
        self.seen.elapsed() < FRESH
    }
}

pub(super) struct Table {
    local: Id,
    buckets: [VecDeque<Entry>; 128], // 每桶最多 K 个已应答节点
}

impl Table {
    pub fn new(local: Id) -> Self {
        Self {
            local,
            buckets: std::array::from_fn(|_| VecDeque::new()),
        }
    }

    fn entries(&self) -> impl Iterator<Item = &Entry> {
        self.buckets.iter().flatten().filter(|entry| entry.fresh())
    }

    // 候选只读查询。第三方声称的冲突既不更新旧节点，也不作为惩罚旧节点的证据。
    pub fn compatible(&self, node: Contact) -> bool {
        if node.id == self.local || node.id == [0; 16] || node.version < 2 || node.tcp_port == 0 {
            return false;
        }
        let mut nearby = 0;
        for entry in self.entries() {
            let known = entry.contact;
            if known.id == node.id || known.address == node.address {
                // 并发查找可能在本轮排队期间先行验证，不让另一份转介改写端口或版本。
                return known == node;
            }
            if known.address.ip() == node.address.ip() && !node.address.ip().is_loopback() {
                return false;
            }
            if subnet(known.address) == subnet(node.address) {
                nearby += 1;
            }
        }
        nearby < MAX_SUBNET
    }

    pub fn known(&self, address: Addr) -> bool {
        self.entries().any(|e| e.contact.address == address)
    }

    pub fn verified(&self, peer: Contact) -> bool {
        self.entries().any(|e| e.contact == peer)
    }

    pub fn nearest(&self, target: Id) -> Vec<Contact> {
        let mut nodes: Vec<_> = self.entries().map(|e| e.contact).collect();
        nodes.sort_unstable_by_key(|n| distance(n.id, target));
        nodes
    }

    // 只有被询问的节点本身应答后才进入此处。满桶时保留既有的健康节点。
    pub fn confirm(&mut self, contact: Contact) -> bool {
        if !self.compatible(contact) {
            return false;
        }
        let i = distance(self.local, contact.id).leading_zeros() as usize;
        let bucket = &mut self.buckets[i];
        bucket.retain(|e| e.fresh() && e.contact.id != contact.id);
        if bucket.len() < K {
            bucket.push_back(Entry {
                contact,
                seen: Instant::now(),
                misses: 0,
            });
        }
        true
    }

    pub fn timeout(&mut self, contact: Contact) {
        let Some(bucket) = self
            .buckets
            .get_mut(distance(self.local, contact.id).leading_zeros() as usize)
        else {
            return;
        };
        bucket.retain_mut(|e| {
            if e.contact == contact {
                e.misses += 1;
            }
            e.misses < 2 && e.fresh()
        });
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    fn node(id: u128, addr: &str) -> Contact {
        Contact {
            id: id.to_be_bytes(),
            address: addr.parse().unwrap(),
            tcp_port: 4662,
            version: 5,
        }
    }

    #[tokio::test(start_paused = true)]
    async fn freshness_conflicts_and_consecutive_misses() {
        let mut table = Table::new([255; 16]);
        let a = node(1, "192.0.2.1:1234");
        assert!(!table.confirm(Contact { id: [255; 16], ..a }));
        assert!(!table.confirm(Contact { id: [0; 16], ..a }));
        assert!(table.confirm(a));
        assert!(!table.confirm(Contact {
            tcp_port: 9999,
            ..a
        }));
        assert!(!table.confirm(Contact { version: 8, ..a }));
        for conflict in [
            node(2, "192.0.2.1:1234"),
            node(2, "192.0.2.1:5678"),
            node(1, "192.0.2.2:1234"),
        ] {
            assert!(!table.compatible(conflict));
            assert!(!table.confirm(conflict));
        }
        table.timeout(a);
        assert!(table.confirm(a));
        table.timeout(a);
        assert_eq!(table.nearest(a.id), [a]);
        table.timeout(a);
        assert!(!table.known(a.address));
        assert!(table.confirm(a));
        tokio::time::advance(FRESH).await;
        assert!(table.nearest(a.id).is_empty());
        assert!(table.confirm(node(1, "192.0.2.2:1234")));
    }

    #[test]
    fn preserves_live_buckets_limits_subnets_and_sorts_full_xor() {
        let mut table = Table::new([255; 16]);
        for i in 1..=K {
            assert!(table.confirm(node(i as u128, &format!("192.0.2.{i}:4567"))));
        }
        let high = 1u128 << 127;
        assert!(!table.compatible(node(high, "192.0.2.40:1234")));
        let extra = node(40, "198.51.100.40:1234");
        // 满桶可接受本次查询结果，但不得为它逐出已确认的健康节点。
        assert!(table.confirm(extra));
        assert!(!table.known(extra.address));
        let other = node(high, "198.51.100.9:1234");
        assert!(table.confirm(other));
        let list = table.nearest(3u128.to_be_bytes());
        assert_eq!(list.len(), K + 1);
        assert_eq!(list[0].id, 3u128.to_be_bytes());
        assert_eq!(list[1].id, 2u128.to_be_bytes());
        assert_eq!(list.last(), Some(&other));
    }
}
