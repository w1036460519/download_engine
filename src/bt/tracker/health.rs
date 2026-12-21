//! 复用真实通告判定可用性。仅保存当前会话的最后结果，不缓存 URL、网络地址或通告参数。
use super::{Failure, Registration, Swarm};
use crate::{EngineHandle, TaskId};
use std::{
    collections::{HashMap, hash_map::Entry},
    sync::{Arc, Mutex},
    time::Duration,
};

#[derive(Debug, Clone, Copy, PartialEq, Eq, serde::Serialize)]
#[serde(rename_all = "snake_case")]
pub enum Reachability {
    Unchecked,
    Available,
    Empty,
    Filtered,
    Blocked,
    Rejected,
    Timeout,
    Unreachable,
    InvalidResponse,
}

impl Reachability {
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

#[derive(Debug, Clone, Copy, PartialEq, Eq, serde::Serialize)]
pub struct TrackerStatus {
    /// 在去重后的原始列表中从 1 开始编号，种子按层展开。随机排列和成功前移不改变编号。
    pub index: usize,
    pub swarm: Swarm,
    pub state: Reachability,
    pub peers: usize,
    pub elapsed_ms: Option<u64>,
}

struct Record {
    epoch: u64,
    sites: Vec<TrackerStatus>,
}

#[derive(Default, Clone)]
pub(crate) struct Registry(Arc<Mutex<HashMap<Registration, Record>>>);

impl Registry {
    pub(super) fn register(
        &self,
        key: Registration,
        epoch: u64,
        sites: Vec<TrackerStatus>,
    ) -> super::Result<()> {
        let mut records = self.0.lock().unwrap();
        let Entry::Vacant(entry) = records.entry(key) else {
            return Err(Failure::Busy);
        };
        entry.insert(Record { epoch, sites });
        Ok(())
    }

    pub(super) fn remove(&self, key: Registration) {
        self.0.lock().unwrap().remove(&key);
    }

    pub(super) fn reset(&self, key: Registration, epoch: u64) {
        if let Some(record) = self.0.lock().unwrap().get_mut(&key) {
            record.epoch = epoch;
            for site in &mut record.sites {
                if site.elapsed_ms.is_some() {
                    site.state = Reachability::Unchecked;
                    site.peers = 0;
                    site.elapsed_ms = None;
                }
            }
        }
    }

    pub(super) fn update(
        &self,
        key: Registration,
        index: usize,
        state: Reachability,
        peers: usize,
        elapsed: Duration,
    ) {
        let mut records = self.0.lock().unwrap();
        let Some(site) = records
            .get_mut(&key)
            .and_then(|r| r.sites.get_mut(index - 1))
        else {
            return;
        };
        site.state = state;
        site.peers = peers;
        site.elapsed_ms = Some(elapsed.as_millis().min(u64::MAX.into()) as u64);
    }
}

/// 仅查询当前网络的活动会话。没有会话时返回空列表，不会触发通告。
pub fn statuses(handle: &EngineHandle, id: TaskId) -> Vec<TrackerStatus> {
    let epoch = handle.network().epoch();
    let records = handle.bt.trackers.0.lock().unwrap();
    [None, Some(Swarm::V1), Some(Swarm::V2)]
        .into_iter()
        .filter_map(|swarm| records.get(&(id, swarm)))
        .filter(|r| r.epoch == epoch)
        .flat_map(|r| r.sites.iter().copied())
        .collect()
}
