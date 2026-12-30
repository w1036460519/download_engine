//! 统一计算物理名额、任务/IP 上限及拨号频率。调用方持有同一份 State 的锁。
use super::*;

impl Network {
    // 仅在有到期候选且物理配额已满时调用。一次只释放一个双向连接。
    pub(crate) fn yield_idle(&self, task: TaskId, limit: usize) {
        let mut s = self.inner.lock().unwrap();
        let used = s.live.values().filter(|c| c.source.task == task).count()
            + s.attempts().filter(|p| p.source.task == task).count();
        if used < limit {
            return;
        }
        if let Some((choked, at, id, conn)) = s.oldest_idle(task) {
            s.cancel_where(|u| u.connection == Some(id));
            drop(s);
            crate::diagnostics::bt(
                task,
                "peer_evicted",
                false,
                format_args!(
                    "state=IdleEvicted conn={conn} choked={choked} idle_ms={}",
                    at.elapsed().as_millis()
                ),
            );
        }
    }

    /// 调度器在全局满额时不会进入拨号路径。仅在确有候选且拨号预算可用时回收一个暂停连接。
    pub(crate) fn make_room(&self) {
        let mut state = self.inner.lock().unwrap();
        if let Ok(limits) = state.limits() {
            state.sweep();
            if state.dialing() < limits.dialing && state.dials.len() < limits.dials_per_second {
                state.release_paused(limits.connections, None, None);
            }
        }
    }
}

impl State {
    fn oldest_idle(&self, task: TaskId) -> Option<(bool, Instant, ConnectionId, u32)> {
        let now = Instant::now();
        self.live
            .iter()
            .filter_map(|(&id, c)| {
                if c.source.task != task
                    || c.source.protocol != Protocol::Bt
                    || *c.pause.as_ref()?.borrow()
                {
                    return None;
                }
                let peer = c.bt.as_ref()?;
                let (since, choked) = peer.status.reclaimable(now)?;
                Some((choked, since, id, peer.conn))
            })
            .min_by_key(|&(choked, at, id, _)| (choked, at, id.0))
    }

    /// 新请求受全局、入站或同 IP 限制时，按连接编号优先回收最早建立的暂停连接。
    /// 共享套接字的上传、下载方向须同时撤销。真正准入前仍会重新检查原有容量约束。
    pub(super) fn release_paused(
        &mut self,
        capacity: usize,
        ip: Option<IpAddr>,
        inbound: Option<usize>,
    ) {
        if capacity == 0 || inbound == Some(0) {
            return;
        }
        let require_incoming = inbound.is_some_and(|limit| self.inbound_count() >= limit);
        if ip.is_none() && !require_incoming && self.total() < capacity {
            return;
        }
        let victim = self
            .live
            .iter()
            .filter(|(_, c)| !require_incoming || c.incoming)
            .filter(|(_, c)| ip.is_none_or(|ip| c.address.ip().to_canonical() == ip.to_canonical()))
            .filter(|(_, c)| c.pause.as_ref().is_some_and(|pause| *pause.borrow()))
            .map(|(&id, _)| id)
            .min_by_key(|id| id.0);
        if let Some(id) = victim {
            self.cancel_where(|stream| stream.connection == Some(id));
        }
    }

    /// 共享服务也要给普通任务让出名额，预留的回调容量不能用于普通连接。
    pub(super) fn ordinary_room(&mut self, limits: Limits) -> bool {
        let capacity = self.ordinary_capacity(limits);
        if self.total() < capacity {
            return true;
        }
        self.release_paused(capacity, None, None);
        self.total() < capacity
    }

    /// 普通连接必须给未使用的 ED2K 回调留出名额。已匹配回调不能再扣一次。
    pub(super) fn ordinary_capacity(&self, limits: Limits) -> usize {
        limits
            .connections
            .saturating_sub(self.remaining_reserve(limits, false))
    }

    pub(super) fn probes(&self) -> usize {
        self.attempts()
            .filter(|p| p.path == Path::Assisted && p.address.is_some())
            .count()
    }
    pub(super) fn attempts(&self) -> impl Iterator<Item = &Pending> {
        self.pending.values().chain(self.draining.values())
    }
    // 匹配成功的回调本身已使用预留容量，不能再次扣除。
    pub(super) fn remaining_reserve(&self, l: Limits, inbound: bool) -> usize {
        let live = self
            .live
            .values()
            .filter(|c| c.path.callback() && (!inbound || c.incoming))
            .count();
        let pending = if inbound {
            self.incoming
                .values()
                .filter(|a| a.callback.is_some())
                .count()
        } else {
            self.pending.values().filter(|p| p.path.callback()).count()
        };
        l.callback_reserve.saturating_sub(live + pending)
    }
    pub(super) fn inbound_count(&self) -> usize {
        self.incoming.len() + self.live.values().filter(|c| c.incoming).count()
    }
    pub(super) fn total(&self) -> usize {
        self.live.len()
            + usize::from(self.server_link.is_some())
            + usize::from(self.dht.is_some())
            + usize::from(self.kad.is_some())
            + self.kad_dialing()
            + self
                .discoveries
                .values()
                .filter(|r| self.quotas.is_none() && r.kind.dedicated())
                .count()
            + self.pending.len()
            + self.draining.len()
            + self
                .incoming
                .values()
                .filter(|a| a.callback.is_none())
                .count()
    }
    pub(super) fn address_count(&self, ip: IpAddr, except: Option<AttemptId>) -> usize {
        let same = |a: SocketAddr| a.ip().to_canonical() == ip.to_canonical();
        self.live.values().filter(|c| same(c.address)).count()
            + self.kad.as_ref().map_or(0, |p| {
                p.pending.iter().filter(|&&a| same(a)).count()
                    + usize::from(p.probe.is_some_and(same))
            })
            + usize::from(self.server_link.as_ref().is_some_and(|a| same(a.address)))
            + self
                .pending
                .iter()
                .chain(&self.draining)
                .filter(|(id, p)| {
                    !(p.callback_wait && p.path == Path::ServerCallback)
                        && Some(**id) != except
                        && p.address.is_some_and(same)
                })
                .count()
            + self.incoming.values().filter(|a| same(a.address)).count()
            + self
                .discoveries
                .values()
                .map(|q| {
                    usize::from(q.address.is_some_and(same))
                        + q.pending.iter().filter(|&&a| same(a)).count()
                })
                .sum::<usize>()
    }
    pub(super) fn check_task(
        &self,
        task: TaskId,
        attempt: Option<AttemptId>,
        connection: Option<ConnectionId>,
        bt_peer: bool,
    ) -> Result<()> {
        let mut conns: HashSet<_> = self
            .draining
            .values()
            .filter(|p| p.source.task == task)
            .map(|p| p.connection)
            .collect();
        for u in self
            .streams
            .values()
            .filter(|u| u.source.task == task && !u.cancel.is_cancelled())
        {
            if let Some(id) = u.connection {
                if connection == Some(id) {
                    return Ok(());
                }
                conns.insert(id);
            }
            if let Some(id) = u.attempt
                && Some(id) != attempt
                && let Some(p) = self.pending.get(&id)
            {
                conns.insert(p.connection);
            }
        }
        // BT 入站与出站共用 Peer 配额。DHT 复用全局套接字，不重复占任务物理名额。
        if bt_peer && conns.len() >= BT_PEERS {
            return Err(NetworkError::Capacity);
        }
        if self.quotas.is_some() {
            return if conns.len() >= self.limits()?.per_task {
                Err(NetworkError::Capacity)
            } else {
                Ok(())
            };
        }
        if conns.len()
            + self
                .discoveries
                .iter()
                .filter(|((id, _), r)| *id == task && r.kind.dedicated())
                .count()
            >= self.limits()?.per_task
        {
            return Err(NetworkError::Capacity);
        }
        Ok(())
    }

    // 准入与管理快照共用同一口径。撤销中的尝试在实际归还额度前仍占名额。
    pub(super) fn dialing(&self) -> usize {
        self.attempts().filter(|p| p.address.is_some()).count()
            + self.server_dialing()
            + self.kad_queries()
            + self.kad_dialing()
            + self
                .discoveries
                .values()
                .filter(|q| self.quotas.is_none() || !matches!(q.kind, DiscoveryKind::Tracker(_)))
                .map(|q| usize::from(q.address.is_some()) + q.pending.len())
                .sum::<usize>()
    }

    pub(super) fn debit_task(
        &mut self,
        task: TaskId,
        address: SocketAddr,
        except: Option<AttemptId>,
    ) -> Result<()> {
        let limit = self.limits()?.dials_per_second;
        let Some(tasks) = &mut self.quotas else {
            return self.debit(address, except);
        };
        let times = tasks.dials.entry(task).or_default();
        if times.len() >= limit {
            return Err(NetworkError::Capacity);
        }
        times.push_back(Instant::now());
        Ok(())
    }

    pub(super) fn debit(&mut self, address: SocketAddr, except: Option<AttemptId>) -> Result<()> {
        let l = self.limits()?;
        if self.address_count(address.ip(), except) >= l.per_ip {
            if l.per_ip > 0 && self.dialing() < l.dialing && self.dials.len() < l.dials_per_second {
                self.release_paused(l.connections, Some(address.ip()), None);
            }
            if self.address_count(address.ip(), except) >= l.per_ip {
                return Err(NetworkError::Capacity);
            }
        }
        self.debit_dial()
    }

    pub(super) fn debit_dial(&mut self) -> Result<()> {
        let l = self.limits()?;
        if self.dialing() >= l.dialing || self.dials.len() >= l.dials_per_second {
            return Err(NetworkError::Capacity);
        }
        self.dials.push_back(Instant::now());
        Ok(())
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::transfer::WindowConfig;

    #[test]
    fn pressure_prefers_idle_unchoked_before_older_choked_and_protects_running() {
        let (net, _signals) = pressure_fixture();
        let task = TaskId(1, 1);
        let now = Instant::now();
        {
            let mut s = net.inner.lock().unwrap();
            for (&id, c) in &mut s.live {
                c.pause.as_ref().unwrap().send_replace(false);
                if id.0 != 4 {
                    c.source.task = task;
                }
                let status = Arc::new(PeerStatus::default());
                let dispatched = now - Duration::from_secs(100 - id.0 * 10);
                status.established(dispatched);
                if id.0 == 3 {
                    status.running(PeerOperation::Download);
                } else {
                    status.idle(id.0 == 1);
                }
                c.bt = Some(pool::BtPeer {
                    identity: [id.0 as u8; 20],
                    status,
                    conn: id.0 as u32,
                });
            }
            for u in s.streams.values_mut() {
                if u.connection != Some(ConnectionId(4)) {
                    u.source.task = task;
                }
            }
        }
        net.yield_idle(task, 4);
        assert_eq!(net.inner.lock().unwrap().live.len(), 4);
        net.yield_idle(task, 3);
        net.yield_idle(task, 3);
        let s = net.inner.lock().unwrap();
        assert_eq!(s.live.len(), 3);
        assert!(!s.live.contains_key(&ConnectionId(2)));
        assert_eq!(s.oldest_idle(task).unwrap().2, ConnectionId(1));
        s.live[&ConnectionId(1)]
            .bt
            .as_ref()
            .unwrap()
            .status
            .established(now);
        assert!(s.oldest_idle(task).is_none());
    }

    /// 双向连接共用同一物理名额，入站和同 IP 上限各自只允许回收匹配的暂停连接。
    #[test]
    fn pressure_reclaims_both_directions_without_touching_unrelated_peers() {
        let (net, signals) = pressure_fixture();
        let mut s = net.inner.lock().unwrap();
        check_paused(&mut s, signals);
    }
    fn pressure_fixture() -> (Network, Vec<tokio::sync::watch::Receiver<bool>>) {
        let pool = Pool::new(
            WindowConfig {
                requests: 1,
                task_requests: 1,
                bytes: 1,
                disk_jobs: 1,
                disk_high: 1,
                disk_low: 0,
            },
            1,
        )
        .unwrap();
        let net = Network::new(Arc::new(Notify::new()), pool, Arc::default());
        let mut signals = Vec::new();
        let mut s = net.inner.lock().unwrap();
        for (serial, ip, incoming, paused) in [
            (1, 1, true, false),
            (2, 2, true, true),
            (3, 1, false, true),
            (4, 1, true, true),
        ] {
            let source = Source {
                serial,
                task: TaskId(1, serial as i64),
                protocol: Protocol::Bt,
                peer: None,
            };
            let id = ConnectionId(serial);
            let (tx, rx) = tokio::sync::watch::channel(paused);
            signals.push(rx);
            s.live.insert(
                id,
                Connection {
                    source,
                    address: ([127, 0, 0, ip], 6881).into(),
                    path: Path::Tcp,
                    incoming,
                    capacity: 2,
                    cancel: CancellationToken::new(),
                    bt: None,
                    pause: Some(tx),
                },
            );
            for direction in [Direction::Download, Direction::Upload] {
                let stream_id = next_id().unwrap();
                s.streams.insert(
                    stream_id,
                    Stream {
                        id: stream_id,
                        source,
                        direction,
                        cancel: CancellationToken::new(),
                        attempt: None,
                        connection: Some(id),
                        error: None,
                        fallback: false,
                    },
                );
            }
        }
        drop(s);
        (net, signals)
    }
    fn check_paused(s: &mut State, signals: Vec<tokio::sync::watch::Receiver<bool>>) {
        // 尚有空位时不得提前驱逐。
        s.release_paused(5, None, Some(4));
        assert_eq!(s.live.len(), 4);
        // #1 在传输、#2 的地址不匹配、#3 非入站，因此只有 #4 符合。
        s.release_paused(4, Some(IpAddr::from([127, 0, 0, 1])), Some(3));
        assert_eq!(s.live.len(), 3);
        assert!(signals[3].has_changed().is_err());
        assert!(
            s.streams
                .values()
                .all(|u| u.cancel.is_cancelled() == (u.connection == Some(ConnectionId(4))))
        );
        // 单独遇到物理上限时按最早建立的顺序回收。
        s.release_paused(3, None, None);
        assert!(signals[1].has_changed().is_err());
        assert!(signals[0].has_changed().is_ok());
        assert!(signals[2].has_changed().is_ok());
    }
}
