//! 统一计算物理名额、任务/IP 上限及拨号频率。调用方持有同一份 State 的锁。
use super::*;

impl State {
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
                .filter(|r| r.kind.dedicated())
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
        if conns.len() + usize::from(self.discoveries.contains_key(&task))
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
                .map(|q| usize::from(q.address.is_some()) + q.pending.len())
                .sum::<usize>()
    }

    pub(super) fn debit(&mut self, address: SocketAddr, except: Option<AttemptId>) -> Result<()> {
        let l = self.limits()?;
        if self.address_count(address.ip(), except) >= l.per_ip {
            return Err(NetworkError::Capacity);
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
