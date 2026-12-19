//! 文件级授权与发包共用网络锁。重启、恢复或重新登记不会使旧来源重新生效。
use super::{KadLease, KadRound, Network, NetworkError, Result, State};
use crate::network::ipv4_scope as scope;
use crate::{Error, Protocol, TaskId, controller::Target};
use std::{collections::HashMap, net::Ipv4Addr, sync::Arc, time::Duration};
use tokio::time::Instant;
use tokio_util::sync::CancellationToken;

const MAX_TASKS: usize = 4096;
const INBOUND_LIFETIME: Duration = Duration::from_secs(30 * 60);

struct Member {
    size: u64,
    grants: [Option<CancellationToken>; 2], // 查源、分享
    active: [usize; 2],
    retired: bool, // 调用方已退出，等待最后一轮查找释放
}

impl Member {
    fn update(&mut self, parent: &CancellationToken, query: bool, publish: bool) {
        for (grant, enabled) in self.grants.iter_mut().zip([query, publish]) {
            if !enabled || self.retired {
                if let Some(old) = grant.take() {
                    old.cancel();
                }
            } else if grant.as_ref().is_none_or(CancellationToken::is_cancelled)
                && !parent.is_cancelled()
            {
                *grant = Some(parent.child_token());
            }
        }
    }
}

struct Inbound {
    user: [u8; 16],
    port: u16,
    at: Instant,
}

#[derive(Default)]
pub(super) struct Files {
    members: HashMap<TaskId, Member>,
    inbound: [Option<Inbound>; 3],
}

impl Files {
    pub(super) fn finish(&mut self, id: TaskId, publish: bool) {
        if let Some(m) = self.members.get_mut(&id) {
            m.active[usize::from(publish)] -= 1;
            if m.retired && m.active == [0; 2] {
                self.members.remove(&id);
            }
        }
    }
}

impl Network {
    pub(crate) fn reconcile_kad(
        &self,
        task: Option<TaskId>,
        rights: impl Fn(TaskId, u64) -> (bool, bool),
    ) {
        let mut s = self.inner.lock().unwrap();
        let Some(port) = &mut s.kad else { return };
        let refresh = |id: TaskId, m: &mut Member| {
            let (query, share) = rights(id, m.size);
            m.update(&port.active, query, share);
        };
        if let Some(id) = task {
            if let Some(m) = port.files.members.get_mut(&id) {
                let before = m.grants.each_ref().map(Option::is_some);
                refresh(id, m);
                if before != m.grants.each_ref().map(Option::is_some) {
                    self.wake_discovery();
                }
            }
        } else {
            for (&id, m) in &mut port.files.members {
                refresh(id, m);
            }
        }
    }

    // 只有已在本机实际监听端口完成 ED2K 入站握手的连接才会进入这里。
    pub(crate) fn ed2k_inbound(&self, epoch: u64, remote: Ipv4Addr, port: u16, user: [u8; 16]) {
        let mut s = self.inner.lock().unwrap();
        if s.epoch == epoch
            && !s.ed2k_paused
            && let Some(kad) = &mut s.kad
        {
            kad.files.inbound[scope(remote)] = Some(Inbound {
                port,
                user,
                at: Instant::now(),
            });
            self.wake_discovery();
        }
    }
}

impl State {
    pub(in crate::network) fn forget_kad_task(&mut self, id: TaskId) {
        if let Some(port) = &mut self.kad
            && let Some(m) = port.files.members.remove(&id)
        {
            for grant in m.grants.into_iter().flatten() {
                grant.cancel();
            }
        }
    }

    pub(in crate::network) fn stop_kad_tasks(&mut self, target: Target, uploads: bool) -> bool {
        let Some(port) = &mut self.kad else {
            return false;
        };
        let mut waiting = false;
        for (&id, m) in &mut port.files.members {
            if !target.matches(id, Protocol::Ed2k) {
                continue;
            }
            for i in usize::from(uploads)..2 {
                if let Some(token) = m.grants[i].take() {
                    token.cancel();
                }
                waiting |= m.active[i] != 0;
            }
        }
        waiting
    }
}

impl KadLease {
    pub fn permissions(&self, id: TaskId) -> Result<[bool; 2]> {
        let s = self.net.inner.lock().unwrap();
        let port = s.kad.as_ref().ok_or(NetworkError::Stale)?;
        let member = port.files.members.get(&id).ok_or(NetworkError::Stale)?;
        Ok(member
            .grants
            .each_ref()
            .map(|g| g.as_ref().is_some_and(|t| !t.is_cancelled())))
    }

    pub fn register(&self, id: TaskId, size: u64) -> Result<()> {
        let mut s = self.net.inner.lock().unwrap();
        let port = s.kad.as_mut().ok_or(NetworkError::Stale)?;
        if self.close.is_cancelled() {
            return Err(NetworkError::Stale);
        }
        if port.files.members.contains_key(&id) {
            return Err(Error::Conflict.into());
        }
        if port.files.members.len() >= MAX_TASKS {
            return Err(NetworkError::Capacity);
        }
        port.files.members.insert(
            id,
            Member {
                size,
                grants: Default::default(),
                active: [0; 2],
                retired: false,
            },
        );
        Ok(())
    }

    pub fn unregister(&self, id: TaskId) {
        let mut s = self.net.inner.lock().unwrap();
        if let Some(port) = &mut s.kad
            && let Some(m) = port.files.members.get_mut(&id)
        {
            m.retired = true;
            m.update(&port.active, false, false);
            if m.active == [0; 2] {
                port.files.members.remove(&id);
            }
        }
    }

    pub fn file_round(self: &Arc<Self>, id: TaskId, publish: bool) -> Result<KadRound> {
        let mut round = self.round()?;
        let mut s = self.net.inner.lock().unwrap();
        let Some(port) = &mut s.kad else {
            return Err(NetworkError::Stale);
        };
        let member = port.files.members.get_mut(&id).ok_or(NetworkError::Stale)?;
        let dir = usize::from(publish);
        let grant = member.grants[dir]
            .as_ref()
            .filter(|g| !g.is_cancelled())
            .ok_or(NetworkError::Policy)?;
        if !publish && round.sources == 0 {
            return Err(NetworkError::Capacity);
        }
        member.active[dir] += 1;
        round.task = Some((id, publish));
        round.cancel = grant.clone();
        Ok(round)
    }

    pub fn reachable(&self, user: [u8; 16], port: u16, remote: Option<Ipv4Addr>) -> bool {
        let s = self.net.inner.lock().unwrap();
        s.kad.as_ref().is_some_and(|p| {
            p.files.inbound.iter().enumerate().any(|(i, proof)| {
                remote.is_none_or(|ip| scope(ip) == i)
                    && proof.as_ref().is_some_and(|v| {
                        v.user == user && v.port == port && v.at.elapsed() < INBOUND_LIFETIME
                    })
            })
        })
    }
}
