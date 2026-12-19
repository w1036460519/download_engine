//! 路由表只吸收通过事务、地址及预期 ID 检查的应答。距离按大端 160 位异或结果排序。
use super::{Addr, Contact, Id};
use std::time::Duration;
use tokio::time::Instant;

pub(super) const K: usize = 8;
const FRESH: Duration = Duration::from_secs(15 * 60);
const MAX_BUCKETS: usize = 161;

pub(super) fn distance(a: Id, b: Id) -> Id {
    std::array::from_fn(|i| a[i] ^ b[i])
}
fn prefix(a: Id, b: Id) -> usize {
    let mut bits = 0;
    for byte in distance(a, b) {
        bits += byte.leading_zeros() as usize;
        if byte != 0 {
            break;
        }
    }
    bits
}

struct Entry {
    contact: Contact, // 已直接验证的节点
    seen: Instant,    // 最近一次有效往返
    failures: u8,     // 仅记录连续的最终超时
}

struct Bucket {
    entries: Vec<Entry>, // 最多八个，优先保留稳定节点
    changed: Instant,    // 已有节点应答、添加及刷新时间
}

/// 第 i 桶恰好与本机共享 i 位前缀，末桶覆盖剩余整个本地子树。
pub(super) struct Table {
    local: Id,
    buckets: Vec<Bucket>,
}

impl Table {
    pub fn new(local: Id) -> Self {
        Self {
            local,
            buckets: vec![Bucket {
                entries: Vec::new(),
                changed: Instant::now(),
            }],
        }
    }
    fn index(&self, id: Id) -> usize {
        prefix(self.local, id).min(self.buckets.len() - 1)
    }
    fn entries(&self) -> impl Iterator<Item = &Entry> {
        self.buckets.iter().flat_map(|b| &b.entries)
    }
    pub fn len(&self) -> usize {
        self.entries().count()
    }
    pub fn nearest(&self, target: Id, exclude: Option<Addr>, fresh_only: bool) -> Vec<Contact> {
        let mut nodes: Vec<_> = self
            .entries()
            .filter(|e| {
                Some(e.contact.addr) != exclude && (!fresh_only || e.seen.elapsed() < FRESH)
            })
            .map(|e| e.contact)
            .collect();
        nodes.sort_unstable_by_key(|n| distance(n.id, target));
        nodes.truncate(K);
        nodes
    }
    pub fn snapshot(&self) -> Vec<Addr> {
        self.entries()
            .filter(|e| e.seen.elapsed() < FRESH)
            .map(|e| e.contact.addr)
            .collect()
    }
    pub fn success(&mut self, contact: Contact) {
        if contact.id == self.local {
            return;
        }
        let now = Instant::now();
        let index = self.index(contact.id);
        let bucket = &mut self.buckets[index];
        if let Some(e) = bucket
            .entries
            .iter_mut()
            .find(|e| e.contact.id == contact.id)
        {
            if e.contact.addr == contact.addr {
                e.seen = now;
                e.failures = 0;
                bucket.changed = now;
            }
            return;
        }
        if self.entries().any(|e| e.contact.addr == contact.addr) {
            return;
        }
        // 同一网段不能靠不同节点标识占满整张表。回环测试由地址策略显式授权。
        if !contact.addr.ip().is_loopback()
            && self
                .entries()
                .filter(|e| super::subnet(e.contact.addr) == super::subnet(contact.addr))
                .count()
                >= 2
        {
            return;
        }
        let depth = prefix(self.local, contact.id);
        loop {
            let i = depth.min(self.buckets.len() - 1);
            if self.buckets[i].entries.len() < K {
                self.buckets[i].entries.push(Entry {
                    contact,
                    seen: now,
                    failures: 0,
                });
                self.buckets[i].changed = now;
                return;
            }
            if i != self.buckets.len() - 1 || self.buckets.len() >= MAX_BUCKETS {
                return;
            }
            let near = self.buckets[i]
                .entries
                .extract_if(.., |e| prefix(self.local, e.contact.id) > i)
                .collect();
            self.buckets.push(Bucket {
                entries: near,
                changed: now,
            });
        }
    }
    pub fn heard(&mut self, contact: Contact) {
        let i = self.index(contact.id);
        if let Some(entry) = self.buckets[i]
            .entries
            .iter_mut()
            .find(|e| e.contact == contact)
        {
            entry.seen = Instant::now();
        }
    }

    pub fn timeout(&mut self, contact: Contact) {
        let i = self.index(contact.id);
        let entries = &mut self.buckets[i].entries;
        if let Some(pos) = entries.iter().position(|e| e.contact == contact) {
            entries[pos].failures += 1;
            if entries[pos].failures >= 2 {
                entries.swap_remove(pos);
            }
        }
    }

    // 每次查找最多维护一个过期桶。先探测最老的节点，再在桶覆盖的范围内执行随机目标查找。
    pub fn refresh(&mut self, mut random: Id) -> Option<(Id, Option<Contact>)> {
        let last = self.buckets.len() - 1;
        let (i, bucket) = self
            .buckets
            .iter_mut()
            .enumerate()
            .filter(|(_, b)| b.changed.elapsed() >= FRESH)
            .min_by_key(|(_, b)| b.changed)?;
        bucket.changed = Instant::now();
        let stale = bucket
            .entries
            .iter()
            .min_by_key(|e| e.seen)
            .filter(|e| e.seen.elapsed() >= FRESH)
            .map(|e| e.contact);
        for bit in 0..i {
            let mask = 128 >> (bit % 8);
            random[bit / 8] = (random[bit / 8] & !mask) | (self.local[bit / 8] & mask);
        }
        if i != last {
            let mask = 128 >> (i % 8);
            random[i / 8] = (random[i / 8] & !mask) | (!self.local[i / 8] & mask);
        }
        Some((random, stale))
    }
}
