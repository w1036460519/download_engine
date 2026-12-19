//! 可选的内存来源索引。先向实际来包端点做直接验证，再受理存储或回复请求。
use super::envelope::Stamp;
use super::{
    Addr, Core, Ed2kError, Error, Id, Node, PeerPolicy, Result, eligible,
    rpc::Calls,
    search::challenge,
    valid,
    wire::{
        Answer, FIND_VALUE, Packet, Request,
        source::{self, Record},
    },
};
use crate::network::KadRound;
use std::{
    collections::{HashMap, HashSet},
    sync::{Arc, Mutex},
    time::Duration,
};
use tokio::time::{Instant, timeout};
use tokio_util::sync::CancellationToken;

const LIFETIME: Duration = Duration::from_secs(5 * 3600);
const MAX_FILES: usize = 256;
const MAX_SOURCES: usize = 32;
const MAX_ACTIVE: usize = 4;
const MAX_PREFIX: usize = 8;
const BATCH: usize = 7; // 包含 Buddy 地址和 32 字符 ID 的最长响应也要小于 1024 字节

struct Entry {
    record: Record,
    until: Instant,
}

#[derive(Default)]
struct Index {
    files: HashMap<Id, Vec<Entry>>,
    expiry: crate::network::Expiry,
}

impl Index {
    fn sweep(&mut self, now: Instant) {
        if !self.expiry.begin_sweep(now) {
            return;
        }
        self.files.retain(|_, entries| {
            entries.retain(|e| self.expiry.retain(e.until, now));
            !entries.is_empty()
        });
    }

    fn add(&mut self, key: Id, record: Record, now: Instant) -> Option<u8> {
        self.sweep(now);
        if self.files.len() >= MAX_FILES && !self.files.contains_key(&key) {
            return None;
        }
        let entries = self.files.entry(key).or_default();
        let prefix = |addr: Addr| u32::from(*addr.ip()) >> 8;
        let mut nearby = 0;
        for entry in entries.iter_mut() {
            let old = entry.record;
            if old.size != record.size {
                return None;
            }
            if old.user == record.user || old.address == record.address {
                // 已通过相同 UDP 端点的往返验证，允许更新失效的 Buddy 或回调能力。
                if old.user != record.user || old.address != record.address || old.udp != record.udp
                {
                    return None;
                }
                entry.record = record;
                entry.until = now + LIFETIME;
                return Some((entries.len() * 100 / MAX_SOURCES) as u8);
            }
            if !record.address.ip().is_loopback() && old.address.ip() == record.address.ip() {
                return None;
            }
            nearby += usize::from(prefix(old.address) == prefix(record.address));
        }
        if entries.len() >= MAX_SOURCES || nearby >= MAX_PREFIX {
            return None;
        }
        let until = now + LIFETIME;
        self.expiry.note(until);
        entries.push(Entry { record, until });
        Some((entries.len() * 100 / MAX_SOURCES) as u8)
    }

    fn get(&mut self, key: Id, size: u64, start: u16, now: Instant) -> Vec<Record> {
        self.sweep(now);
        self.files
            .get(&key)
            .into_iter()
            .flatten()
            .skip(usize::from(start))
            .map(|e| e.record)
            .filter(|r| r.size == Some(size))
            .collect()
    }
}

pub(super) struct Store {
    index: Mutex<Index>,
    active: Mutex<HashSet<Addr>>,
    allow: PeerPolicy,
    stop: CancellationToken,
}

/// 获准为其他节点保存直连来源的服务。丢弃即停止应答并撤销正在验证的请求。
#[must_use]
pub struct IndexService(Arc<Store>);
impl Drop for IndexService {
    fn drop(&mut self) {
        self.0.stop.cancel();
    }
}
impl IndexService {
    /// 当前未过期的来源数量。服务关闭后返回零。
    pub fn sources(&self) -> usize {
        if self.0.stop.is_cancelled() {
            return 0;
        }
        let mut index = self.0.index.lock().unwrap();
        index.sweep(Instant::now());
        index.files.values().map(Vec::len).sum()
    }
}

impl Node {
    /// 启用有界来源索引。仅在地址政策允许后保存或转交 TCP 来源，不读写本机任务。
    pub fn serve_sources(&self, allow: PeerPolicy) -> Result<IndexService> {
        let core = self.core()?;
        let mut owner = core.index.lock().unwrap();
        if owner.upgrade().is_some_and(|s| !s.stop.is_cancelled()) {
            return Err(Error::Busy.into());
        }
        let store = Arc::new(Store {
            index: Mutex::default(),
            active: Mutex::default(),
            allow,
            stop: core.lease.close.child_token(),
        });
        *owner = Arc::downgrade(&store);
        Ok(IndexService(store))
    }
}

struct Serving(Arc<Store>, Addr, Stamp);
impl Drop for Serving {
    fn drop(&mut self) {
        self.0.active.lock().unwrap().remove(&self.1);
    }
}

impl Core {
    pub(super) fn serve(
        self: &Arc<Self>,
        round: KadRound,
        addr: Addr,
        packet: Packet,
        stamp: Stamp,
    ) {
        let Some(store) = self.index.lock().unwrap().upgrade() else {
            return;
        };
        let target = match &packet {
            Packet::Offer { target, record }
                if valid(record.address)
                    && (store.allow)(record.address)
                    && record.size.is_some_and(|s| record.supports(s)) =>
            {
                *target
            }
            Packet::Query { target, size, .. } if *size != 0 => *target,
            _ => return,
        };
        if store.stop.is_cancelled() || !eligible(self.local.id, target, addr) {
            return;
        }
        {
            let mut active = store.active.lock().unwrap();
            if active.len() >= MAX_ACTIVE || !active.insert(addr) {
                return;
            }
        }
        let serving = Serving(store, addr, stamp);
        let core = self.clone();
        tokio::spawn(async move {
            tokio::select! {
                biased;
                _=round.cancel.cancelled()=>{},
                _=serving.0.stop.cancelled()=>{},
                _=timeout(round.timeout,serving.process(&core,&round,target,packet))=>{},
            }
        });
    }
}

impl Serving {
    async fn process(
        &self,
        core: &Core,
        round: &KadRound,
        target: Id,
        packet: Packet,
    ) -> Result<()> {
        let store = &self.0;
        let addr = self.1;
        let mut calls = Calls::new(core, round);
        calls.return_path = self.2;
        // 请求没有签名。按实际 IP 和 UDP 端口取节点身份，再用不可预测目标验证往返。
        // 引导和验证阶段都不采纳转介，不将来源发布当成路由更新。
        let Answer::Bootstrap(sender, _) = calls.request(addr, Request::Bootstrap, None).await?
        else {
            return Err(Ed2kError::Wire);
        };
        if !core.table.lock().unwrap().compatible(sender)
            || matches!(&packet,
            Packet::Offer{record,..} if record.address.port()!=sender.tcp_port)
        {
            return Err(Ed2kError::Wire);
        }
        calls
            .request(
                addr,
                Request::Find {
                    target: challenge(target)?,
                    receiver: sender.id,
                    count: FIND_VALUE,
                },
                Some(sender),
            )
            .await?;
        if round.cancel.is_cancelled() || store.stop.is_cancelled() || !core.allowed(addr) {
            return Err(Ed2kError::Cancelled);
        }
        match packet {
            Packet::Offer { record, .. } if (store.allow)(record.address) => {
                let load = store
                    .index
                    .lock()
                    .unwrap()
                    .add(target, record, Instant::now());
                if let Some(load) = load {
                    core.reply(round, addr, &source::ack(target, load), self.2, || {
                        !store.stop.is_cancelled() && (store.allow)(record.address)
                    })
                    .await?;
                }
            }
            Packet::Query { start, size, .. } => {
                let mut records =
                    store
                        .index
                        .lock()
                        .unwrap()
                        .get(target, size, start, Instant::now());
                // 不向公网泄露本机或内网来源。空结果依照参考客户端保持静默。
                records.retain(|r| {
                    (store.allow)(r.address)
                        && crate::network::ipv4_scope(*r.address.ip())
                            == crate::network::ipv4_scope(*addr.ip())
                        && r.address.ip().is_loopback() == addr.ip().is_loopback()
                        && r.address.ip().is_private() == addr.ip().is_private()
                });
                for batch in records.chunks(BATCH) {
                    core.reply(
                        round,
                        addr,
                        &source::answer(core.local.id, target, batch),
                        self.2,
                        || {
                            if store.stop.is_cancelled()
                                || !batch.iter().all(|r| (store.allow)(r.address))
                            {
                                return false;
                            }
                            // 等待令牌时记录可能过期。外部策略在索引锁外调用。
                            let index = store.index.lock().unwrap();
                            let now = Instant::now();
                            index.files.get(&target).is_some_and(|entries| {
                                batch.iter().all(|r| {
                                    entries.iter().any(|e| e.until > now && e.record == *r)
                                })
                            })
                        },
                    )
                    .await?;
                }
            }
            _ => {}
        }
        Ok(())
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    fn item(i: u8) -> Record {
        Record {
            kind: source::Kind::Direct,
            user: [i; 16],
            address: format!("192.0.2.{i}:4000").parse().unwrap(),
            udp: 4665,
            size: Some(13),
            large: false,
            options: 0,
        }
    }
    #[test]
    fn expiry_renewal_conflicts_and_offset_are_per_source() {
        let now = Instant::now();
        let key = [7; 16];
        let mut index = Index::default();
        let a = item(1);
        let b = item(2);
        assert!(index.add(key, a, now).is_some());
        for bad in [
            Record { size: Some(5), ..b },
            Record { user: a.user, ..b },
            Record {
                address: a.address,
                ..b
            },
            Record {
                address: "192.0.2.1:5555".parse().unwrap(),
                ..b
            },
        ] {
            assert_eq!(index.add(key, bad, now), None);
        }
        assert!(index.add(key, b, now).is_some());
        assert!(index.get(key, 12, 0, now).is_empty());
        assert_eq!(index.get(key, 13, 1, now), [b]);
        let later = now + Duration::from_secs(30);
        assert!(index.add(key, a, later).is_some());
        assert_eq!(index.get(key, 13, 0, now + LIFETIME), [a]);
        assert!(index.get(key, 13, 0, later + LIFETIME).is_empty());
        assert!(index.files.is_empty());
    }

    #[test]
    fn callback_renewal_replaces_only_the_same_confirmed_publisher() {
        let now = Instant::now();
        let mut idx = Index::default();
        let original = item(1);
        let key = [1; 16];
        let new = Record {
            kind: source::Kind::Buddy {
                via: "192.0.2.3:4672".parse().unwrap(),
                wire_id: [8; 16],
            },
            ..original
        };
        assert!(idx.add(key, original, now).is_some());
        assert!(idx.add(key, new, now).is_some());
        assert_eq!(
            idx.add(
                key,
                Record {
                    udp: 4444,
                    ..original
                },
                now
            ),
            None
        );
        assert_eq!(idx.get(key, 13, 0, now), [new]);
    }

    #[test]
    fn active_keys_and_prefixes_keep_their_space_until_expiry() {
        let now = Instant::now();
        let mut index = Index::default();
        let key = [1; 16];
        for n in 1..=MAX_PREFIX {
            assert!(index.add(key, item(n as u8), now).is_some());
        }
        assert!(index.add(key, item(10), now).is_none());
        for id in 1..MAX_FILES {
            assert!(
                index
                    .add((id as u128).to_be_bytes(), item(1), now)
                    .is_some()
            );
        }
        assert!(index.add([9; 16], item(1), now).is_none());
        assert_eq!(index.get(key, 13, 0, now).len(), MAX_PREFIX);
        assert!(index.add([9; 16], item(1), now + LIFETIME).is_some());
        assert_eq!(index.files.len(), 1);
    }

    #[test]
    fn public_index_needs_a_close_key() {
        let remote = "198.51.100.7:4665".parse().unwrap();
        let target = [1; 16];
        assert!(eligible(target, target, remote));
        assert!(!eligible([9; 16], target, remote));
        assert!(!eligible([0; 16], [0; 16], remote));
        assert!(eligible([9; 16], target, "127.0.0.1:4665".parse().unwrap()));
    }
}
