//! “同时下载数”只决定哪些任务可以开始联网。运行中的任务互不借用连接、拨号和正文窗口。
use super::*;

pub(super) struct TaskQuotas {
    slots: usize,
    pub(super) running: Vec<(TaskId, Protocol, CancellationToken)>,
    pub dials: HashMap<TaskId, VecDeque<Instant>>,
}

impl TaskQuotas {
    pub fn new(slots: usize) -> Self {
        Self {
            slots,
            running: Vec::new(),
            dials: HashMap::new(),
        }
    }
}

/// 跟随实际驱动的生命周期，所有返回、错误和取消路径都会归还下载名额。
pub(crate) struct DownloadSlot {
    owner: Option<(Network, TaskId)>,
    stop: CancellationToken,
}

impl DownloadSlot {
    pub fn cancelled(&self) -> bool {
        self.stop.is_cancelled()
    }
    pub async fn revoked(&self) {
        self.stop.cancelled().await;
    }
}

impl Drop for DownloadSlot {
    fn drop(&mut self) {
        if let Some((net, id)) = &self.owner {
            let mut state = net.inner.lock().unwrap();
            if let Some(q) = &mut state.quotas {
                q.running.retain(|(task, _, _)| task != id);
            }
            if self.stop.is_cancelled() {
                state.sources.retain(|src, _| src.task != *id);
            }
            drop(state);
            net.wake_discovery();
        }
    }
}

impl Network {
    pub(crate) fn start_download(&self, id: TaskId, protocol: Protocol) -> Option<DownloadSlot> {
        let mut state = self.inner.lock().unwrap();
        let stop = CancellationToken::new();
        let owner = if let Some(q) = &mut state.quotas {
            if q.running.len() >= q.slots || q.running.iter().any(|(task, _, _)| *task == id) {
                return None;
            }
            q.running.push((id, protocol, stop.clone()));
            Some((self.clone(), id))
        } else {
            None
        };
        Some(DownloadSlot { owner, stop })
    }

    // 出站 future 已由 Peer 驱动计数，入站会话由监听器持有，两者共用物理上限。
    pub(crate) fn peer_room(&self, task: TaskId, limit: usize, pending: usize) -> usize {
        let state = self.inner.lock().unwrap();
        let Some(q) = &state.quotas else { return limit };
        let incoming = state
            .live
            .values()
            .filter(|c| c.incoming && c.source.task == task)
            .count();
        let used = q.dials.get(&task).map_or(0, VecDeque::len);
        let rate = state.limits.map_or(0, |l| l.dials_per_second);
        limit
            .saturating_sub(incoming)
            .min(pending.saturating_add(rate.saturating_sub(used)))
    }

    pub(crate) fn set_download_slots(&self, slots: usize) {
        if let Some(q) = &mut self.inner.lock().unwrap().quotas {
            q.slots = slots;
            for (_, _, stop) in q.running.iter().skip(slots) {
                stop.cancel();
            }
        }
    }

    pub(super) fn cancel_downloads(&self, target: Target) {
        let mut state = self.inner.lock().unwrap();
        state
            .sources
            .retain(|src, _| !target.matches(src.task, src.protocol));
        if let Some(q) = &mut state.quotas {
            for (task, protocol, stop) in &q.running {
                if target.matches(*task, *protocol) {
                    q.dials.remove(task);
                    stop.cancel();
                }
            }
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn task_dials_are_independent_while_download_admission_follows_settings() {
        let net = fixture::isolated(32, 1, Duration::from_secs(5));
        net.scope_by_task(2);
        let (a, b, c) = (TaskId(1, 1), TaskId(1, 2), TaskId(1, 3));
        let first = net.start_download(a, Protocol::Bt).unwrap();
        let second = net.start_download(b, Protocol::Bt).unwrap();
        assert!(net.start_download(c, Protocol::Http).is_none());
        let addr = "127.0.0.1:9999".parse().unwrap();
        let mut s = net.inner.lock().unwrap();
        s.debit_task(a, addr, None).unwrap();
        assert_eq!(s.debit_task(a, addr, None), Err(NetworkError::Capacity));
        s.debit_task(b, addr, None).unwrap();
        drop(s);
        assert!(net.task_dial_retry(a).is_some());
        assert!(net.task_dial_retry(c).is_none());
        assert!(net.dial_retry().is_none());
        net.set_download_slots(1);
        assert!(second.cancelled() && !first.cancelled());
        drop(second);
        net.pause(Target::Task(a));
        assert!(first.cancelled());
        drop(first);
        assert!(net.start_download(c, Protocol::Http).is_some());
    }

    #[test]
    fn tracker_slots_are_per_task_and_do_not_charge_peer_capacity() {
        let net = fixture::isolated(32, 1, Duration::from_secs(5));
        net.scope_by_task(2);
        let mut limits = net.inner.lock().unwrap().limits().unwrap();
        limits.dialing = usize::MAX;
        net.configure(limits, Policy::default()).unwrap();
        let mut requests = Vec::new();
        for task in [TaskId(1, 1), TaskId(1, 2)] {
            let claim = || net.discover(task, DiscoveryKind::Tracker(BT_TRACKERS));
            for _ in 0..BT_TRACKERS {
                let request = claim().unwrap();
                request.dial("127.0.0.1:6666".parse().unwrap()).unwrap();
                requests.push(request);
            }
            assert!(matches!(claim(), Err(NetworkError::Capacity)));
            let s = net.inner.lock().unwrap();
            s.check_task(task, None, None, true).unwrap();
        }
        assert_eq!(net.usage().discoveries, 40);
        assert_eq!(net.usage().occupied, 0);
        assert_eq!(net.usage().recent_dials, 0);
        requests.pop();
        assert!(
            net.discover(TaskId(1, 2), DiscoveryKind::Tracker(BT_TRACKERS))
                .is_ok()
        );
        assert!(matches!(
            net.discover(TaskId(1, 1), DiscoveryKind::Tracker(BT_TRACKERS)),
            Err(NetworkError::Capacity)
        ));
    }
}
