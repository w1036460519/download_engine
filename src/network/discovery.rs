//! 宿主按任务为 Tracker 调度独立槽位。发现端点没有 Peer 身份，不进入协助或复用流程。
use super::*;

#[derive(Clone, Copy, PartialEq, Eq)]
pub(crate) enum DiscoveryKind {
    Tracker(u8), // 任务当前允许的通告并发，仍受网络硬上限约束
    Dht,         // 复用引擎的 UDP 端口
    Ed2kQueue,   // 仅对已排队的 Peer 单次 UDP 重询
}

impl DiscoveryKind {
    pub(crate) fn protocol(self) -> Protocol {
        match self {
            Self::Tracker(_) | Self::Dht => Protocol::Bt,
            Self::Ed2kQueue => Protocol::Ed2k,
        }
    }
    pub(super) fn dedicated(self) -> bool {
        !matches!(self, Self::Dht)
    }
}

pub(super) struct Request {
    pub kind: DiscoveryKind,
    pub publishing: bool,            // 仅发布阶段受单独停止分享约束
    pub pending: Vec<SocketAddr>,    // 正在等待 DHT 回答的地址，按事务归还
    pub address: Option<SocketAddr>, // 解析和策略检查结束后才扣实际地址额度
    pub cancel: CancellationToken,   // 网络换代、暂停和删除时撤销
}

pub(crate) struct Discovery {
    net: Network,
    task: (TaskId, u8),
    pub epoch: u64,     // DNS 和响应均绑定该版本
    pub limits: Limits, // 限制解析结果数量及本轮时限
    pub cancel: CancellationToken,
}

impl Drop for Discovery {
    fn drop(&mut self) {
        self.net
            .inner
            .lock()
            .unwrap()
            .discoveries
            .remove(&self.task);
        self.net.changed.notify_one();
    }
}

// 请求一旦结束或被取消，立即恢复同任务的正常发现能力。网络切换后老请求
// 不得影响新网络的调度。其他任务和协议始终可以使用这些空闲名额。
pub(crate) struct Introduction {
    net: Network,
    key: (TaskId, u64),
}

impl Drop for Introduction {
    fn drop(&mut self) {
        let mut state = self.net.inner.lock().unwrap();
        if let Some(count) = state.introductions.get_mut(&self.key) {
            *count -= 1;
            if *count == 0 {
                state.introductions.remove(&self.key);
            }
        }
    }
}

impl Network {
    pub(crate) fn awaiting_connect(&self, task: TaskId, epoch: u64) -> Introduction {
        let key = (task, epoch);
        *self
            .inner
            .lock()
            .unwrap()
            .introductions
            .entry(key)
            .or_default() += 1;
        Introduction {
            net: self.clone(),
            key,
        }
    }
    pub(crate) fn pending_introductions(&self, task: TaskId, epoch: u64) -> usize {
        self.inner
            .lock()
            .unwrap()
            .introductions
            .get(&(task, epoch))
            .copied()
            .unwrap_or(0)
    }
}

impl State {
    // 只调整新拨号顺序。真实占用仍以网络层的在途拨号为准，不重复计费。
    fn bt_turn(&mut self, task: TaskId, room: usize, now: Instant) -> usize {
        self.bt_waiting.retain(|(_, expires)| *expires > now);
        if room > 0 && self.bt_waiting.is_empty() {
            return room;
        }
        // 现有拨号滑窗为一秒。等待提示跨过这次重试，失去需求后自行失效。
        let until = now + Duration::from_millis(1500);
        if let Some((_, expires)) = self.bt_waiting.iter_mut().find(|(id, _)| *id == task) {
            *expires = until;
        } else {
            self.bt_waiting.push_back((task, until));
        }
        if room == 0 {
            return 0;
        }
        let winner = self
            .bt_waiting
            .iter()
            .enumerate()
            .min_by_key(|(_, (id, _))| {
                self.attempts()
                    .filter(|p| p.source.task == *id && p.address.is_some())
                    .count()
                    + self
                        .discoveries
                        .iter()
                        .filter(|((owner, _), r)| owner == id && r.address.is_some())
                        .count()
            })
            .map(|(i, _)| i)
            .unwrap();
        if self.bt_waiting[winner].0 != task {
            return 0;
        }
        self.bt_waiting.remove(winner);
        if self.bt_waiting.is_empty() { room } else { 1 }
    }

    fn debit_discovery(&mut self, task: TaskId, address: SocketAddr) -> Result<()> {
        if let Some(&waiting) = self.introductions.get(&(task, self.epoch))
            && self.dialing().saturating_add(waiting) >= self.limits()?.dialing
        {
            return Err(NetworkError::Capacity);
        }
        self.debit_task(task, address, None)
    }
}

impl Discovery {
    pub(crate) fn dial(&self, address: SocketAddr) -> Result<()> {
        let mut state = self.net.inner.lock().unwrap();
        if self.cancel.is_cancelled() || state.epoch != self.epoch {
            return Err(NetworkError::Stale);
        }
        if !address_ok(address) {
            return Err(NetworkError::Policy);
        }
        state.sweep();
        let entry = state
            .discoveries
            .get_mut(&self.task)
            .ok_or(NetworkError::Stale)?;
        // 换地址前上一次的套接字必须已经退出。
        entry.address = None;
        if self.task.1 != 0
            && !state.bt_waiting.is_empty()
            && state.bt_turn(self.task.0, 1, Instant::now()) == 0
        {
            return Err(NetworkError::Capacity);
        }
        // Tracker 的一次性 HTTP/UDP 交换仅占通告槽，不消耗 Peer 拨号次数。
        if self.task.1 == 0 || state.quotas.is_none() {
            state.debit_discovery(self.task.0, address)?;
        }
        state
            .discoveries
            .get_mut(&self.task)
            .ok_or(NetworkError::Stale)?
            .address = Some(address);
        Ok(())
    }
}

impl Network {
    pub(crate) fn bt_dial_room(&self, task: TaskId, epoch: u64, room: usize) -> usize {
        let mut state = self.inner.lock().unwrap();
        if state.epoch != epoch || state.bt_paused || state.closed {
            return 0;
        }
        state.bt_turn(task, room, Instant::now())
    }

    // 网络代号和授权必须在同一把锁下读取，避免新授权搭配旧网络。
    pub(crate) fn bt_grant(&self) -> (u64, CancellationToken) {
        let s = self.inner.lock().unwrap();
        (s.epoch, s.bt_grants.child_token())
    }

    // 联合候选的上限与当前网络配置保持一致，已关闭 P2P 或强制代理时禁止取出直连地址。
    pub(crate) fn peer_candidates(&self, protocol: Protocol) -> Result<(u64, usize)> {
        let s = self.inner.lock().unwrap();
        let limits = s.limits()?;
        if !s.policy.p2p || s.policy.proxy.is_some() || s.peer_paused(protocol) {
            return Err(NetworkError::Policy);
        }
        Ok((s.epoch, limits.sources))
    }

    // PEX 使用已建立的 BT 连接，不再占用独立拨号名额。候选总量跟随网络来源上限。
    pub(crate) fn pex_capacity(&self, task: TaskId, epoch: u64) -> Result<usize> {
        let s = self.inner.lock().unwrap();
        if s.epoch != epoch {
            return Err(NetworkError::Stale);
        }
        if !s.policy.p2p || s.policy.proxy.is_some() || s.private_torrents.contains(&task) {
            return Err(NetworkError::Policy);
        }
        Ok(s.limits()?.sources.min(512))
    }

    pub(crate) fn retire_private(&self, task: TaskId) {
        let mut s = self.inner.lock().unwrap();
        if s.privacy.get(&task) == Some(&true) {
            s.cancel_where(|u| u.source.task == task);
            s.sources.retain(|src, _| src.task != task);
        }
    }

    // 在任务交给调用方前锁定私有来源属性，禁止后续登记的普通来源开启会合。
    pub(crate) fn protect_private(&self, task: TaskId) -> Result<()> {
        let mut s = self.inner.lock().unwrap();
        if s.privacy.get(&task) == Some(&false) {
            return Err(Error::Conflict.into());
        }
        s.privacy.insert(task, true);
        s.private_torrents.insert(task);
        Ok(())
    }

    pub(crate) fn wake_discovery(&self) {
        self.signals.send_replace(());
    }

    pub(crate) fn changes(&self) -> tokio::sync::watch::Receiver<()> {
        self.signals.subscribe()
    }

    pub(crate) fn discover(&self, task: TaskId, kind: DiscoveryKind) -> Result<Discovery> {
        let mut s = self.inner.lock().unwrap();
        let limits = s.limits()?;
        if !s.policy.p2p || s.policy.proxy.is_some() {
            return Err(NetworkError::Policy);
        }
        s.sweep();
        if kind == DiscoveryKind::Dht
            && (s.private_torrents.contains(&task)
                || s.dht.as_ref().is_none_or(CancellationToken::is_cancelled)
                || s.bt_paused)
        {
            return Err(NetworkError::Policy);
        }
        if kind == DiscoveryKind::Ed2kQueue && s.ed2k_paused {
            return Err(NetworkError::Policy);
        }
        // 两个 Swarm 共用同一任务的 Tracker 通告槽。
        // DHT 和 ED2K 的逻辑轮次使用槽 0，仍按原有上限准入。
        let slot = if let DiscoveryKind::Tracker(limit) = kind {
            // 缩容时原有许可继续有效。必须统计所有槽，不能只检查低编号槽是否空闲。
            if s.discoveries
                .keys()
                .filter(|(id, n)| *id == task && *n != 0)
                .count()
                >= usize::from(limit)
            {
                return Err(NetworkError::Capacity);
            }
            (1..=BT_TRACKERS)
                .find(|slot| !s.discoveries.contains_key(&(task, *slot)))
                .ok_or(NetworkError::Capacity)?
        } else {
            0
        };
        if s.discoveries.contains_key(&(task, slot))
            || slot == 0
                && s.quotas.is_none()
                && s.discoveries.keys().filter(|(_, n)| *n == 0).count() >= 4
            || slot != 0 && s.discoveries.keys().filter(|(_, n)| *n != 0).count() >= limits.dialing
            || limits.routes == 0
            || limits.dialing == 0
            || limits.dials_per_second == 0
        {
            return Err(NetworkError::Capacity);
        }
        if kind.dedicated() && s.quotas.is_none() {
            s.check_task(task, None, None, false)?;
        }
        if kind.dedicated() && s.quotas.is_none() && !s.ordinary_room(limits) {
            return Err(NetworkError::Capacity);
        }
        let cancel = CancellationToken::new();
        let task = (task, slot);
        s.discoveries.insert(
            task,
            Request {
                kind,
                publishing: false,
                pending: Vec::new(),
                address: None,
                cancel: cancel.clone(),
            },
        );
        Ok(Discovery {
            net: self.clone(),
            task,
            limits,
            cancel,
            epoch: s.epoch,
        })
    }
}

impl State {
    pub(super) fn cancel_discovery(&self, target: Target, uploads: bool) -> bool {
        let mut waiting = false;
        for (&(id, _), request) in &self.discoveries {
            if target.matches(id, request.kind.protocol()) && (!uploads || request.publishing) {
                request.cancel.cancel();
                waiting = true;
            }
        }
        waiting
    }
}

// 套接字属于引擎，单次查找只占用逻辑查询与在途地址额度。
pub(crate) struct DhtLease {
    net: Network,                  // 关闭时仍可回收物理名额
    pub cancel: CancellationToken, // 离线、换网、代理变化、禁用 P2P 或关闭
    pub epoch: u64,                // 创建端口时的网络版本
}

impl Network {
    pub(crate) fn same(&self, other: &Network) -> bool {
        Arc::ptr_eq(&self.inner, &other.inner)
    }

    pub(crate) fn pause_bt_ports(&self, paused: bool) {
        let mut s = self.inner.lock().unwrap();
        if s.bt_paused != paused {
            s.bt_paused = paused;
            if paused {
                s.revoke_handshakes(Protocol::Bt);
            }
            s.bt_generation = s.bt_generation.wrapping_add(1);
        }
    }

    pub(crate) fn dht_lease(&self) -> Result<DhtLease> {
        let mut s = self.inner.lock().unwrap();
        let limits = s.limits()?;
        if !s.policy.p2p || s.policy.proxy.is_some() || s.bt_paused {
            return Err(NetworkError::Policy);
        }
        s.sweep();
        if s.dht.is_some() || !s.ordinary_room(limits) {
            return Err(NetworkError::Capacity);
        }
        let cancel = CancellationToken::new();
        s.dht = Some(cancel.clone());
        Ok(DhtLease {
            net: self.clone(),
            epoch: s.epoch,
            cancel,
        })
    }
}

impl State {
    pub(super) fn peer_paused(&self, protocol: Protocol) -> bool {
        match protocol {
            Protocol::Bt => self.bt_paused,
            Protocol::Ed2k => self.ed2k_paused,
            Protocol::Http => true,
        }
    }

    pub(super) fn invalidate_hints(&mut self, target: Target) {
        self.hints.retain(|&task, token| {
            if target.matches(task, Protocol::Ed2k) {
                token.cancel();
                return false;
            }
            true
        });
    }

    pub(super) fn cancel_bt_discovery(&mut self) {
        self.bt_waiting.clear();
        self.bt_grants.cancel();
        self.bt_grants = CancellationToken::new();
        for token in self.utp.iter().flatten() {
            token.cancel();
        }
        if let Some(token) = &self.dht {
            token.cancel();
        }
    }
}

impl DhtLease {
    pub(crate) fn generation(&self) -> Option<u64> {
        let state = self.net.inner.lock().unwrap();
        (!state.bt_paused && !self.cancel.is_cancelled()).then_some(state.bt_generation)
    }

    // 限速等待之后在实际非阻塞写入处复核网络与任务撤销，避免暂停返回后发出排队的消息。
    pub(crate) fn send(
        &self,
        generation: u64,
        request: Option<&CancellationToken>,
        socket: &tokio::net::UdpSocket,
        packet: &[u8],
        addr: SocketAddr,
    ) -> std::io::Result<usize> {
        let state = self.net.inner.lock().unwrap();
        if state.bt_paused
            || state.bt_generation != generation
            || self.cancel.is_cancelled()
            || request.is_some_and(CancellationToken::is_cancelled)
        {
            return Err(std::io::ErrorKind::Interrupted.into());
        }
        socket.try_send_to(packet, addr)
    }
}

impl Drop for DhtLease {
    fn drop(&mut self) {
        self.cancel.cancel();
        self.net.inner.lock().unwrap().dht = None;
        self.net.changed.notify_one();
    }
}

pub(crate) struct Query<'a> {
    round: &'a Discovery,
    address: SocketAddr,
}
impl Discovery {
    // 在重新读取授权之前登记意图。此后停止分享必须等已批准的发送退出。
    pub(crate) fn publishing(&self) -> Result<()> {
        let mut s = self.net.inner.lock().unwrap();
        if self.cancel.is_cancelled() {
            return Err(NetworkError::Stale);
        }
        s.discoveries
            .get_mut(&self.task)
            .ok_or(NetworkError::Stale)?
            .publishing = true;
        Ok(())
    }

    pub(crate) fn query(&self, address: SocketAddr) -> Result<Query<'_>> {
        let mut s = self.net.inner.lock().unwrap();
        if self.cancel.is_cancelled() || self.epoch != s.epoch || s.bt_paused {
            return Err(NetworkError::Stale);
        }
        let round = s.discoveries.get(&self.task).ok_or(NetworkError::Stale)?;
        if round.kind != DiscoveryKind::Dht
            || !address_ok(address)
            || round.pending.contains(&address)
        {
            return Err(NetworkError::Policy);
        }
        s.sweep();
        s.debit_discovery(self.task.0, address)?;
        s.discoveries
            .get_mut(&self.task)
            .ok_or(NetworkError::Stale)?
            .pending
            .push(address);
        Ok(Query {
            round: self,
            address,
        })
    }
}
impl Drop for Query<'_> {
    fn drop(&mut self) {
        if let Some(q) = self
            .round
            .net
            .inner
            .lock()
            .unwrap()
            .discoveries
            .get_mut(&self.round.task)
        {
            q.pending.retain(|a| *a != self.address);
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn competing_tasks_rotate_and_unused_turns_expire() {
        let net = fixture::isolated(32, 4, Duration::from_secs(5));
        let mut s = net.inner.lock().unwrap();
        let a = TaskId(1, 1);
        let b = TaskId(1, 2);
        let now = Instant::now();
        assert_eq!(s.bt_turn(a, 16, now), 16);
        for _ in 0..3 {
            assert_eq!(s.bt_turn(b, 0, now), 0);
        }
        assert_eq!(s.bt_waiting.len(), 1);
        assert_eq!(s.bt_turn(a, 2, now), 0);
        assert_eq!(s.bt_turn(b, 2, now), 1);
        assert_eq!(s.bt_turn(b, 1, now), 0);
        assert_eq!(s.bt_turn(a, 1, now), 1);
        assert_eq!(s.bt_turn(a, 16, now + Duration::from_secs(2)), 16);
        assert!(s.bt_waiting.is_empty());
    }

    #[test]
    fn shrinking_tracker_budget_counts_high_slots_without_cancelling_them() {
        let net = fixture::isolated(32, 4, Duration::from_secs(5));
        let mut limits = net.inner.lock().unwrap().limits().unwrap();
        limits.connections = 20;
        limits.per_task = 20;
        limits.dialing = 20;
        net.configure(limits, Policy::default()).unwrap();
        let task = TaskId(1, 9);
        let claim = |limit| net.discover(task, DiscoveryKind::Tracker(limit));
        let mut active: Vec<_> = (0..20).map(|_| claim(20).unwrap()).collect();
        assert!(matches!(claim(20), Err(NetworkError::Capacity)));
        active.drain(..19);
        assert!(active.iter().all(|slot| !slot.cancel.is_cancelled()));
        assert!(matches!(claim(1), Err(NetworkError::Capacity)));
        active.pop();
        active.push(claim(1).unwrap());
        assert!(matches!(claim(1), Err(NetworkError::Capacity)));
        active.push(claim(8).unwrap());
        assert_eq!(net.usage().discoveries, 2);
        drop(active);
        assert_eq!(net.usage().discoveries, 0);
    }
}
