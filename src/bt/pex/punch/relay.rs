//! 三种角色共享扩展编号，但请求、应答和邀请分别校验。禁止把会合当作任意地址拨号入口。
use super::*;
use crate::bt::pex::book::Contact;

impl Channel {
    pub(in crate::bt) fn holepunch(&self, body: &[u8]) -> Result<()> {
        if !self.can_punch() || !self.core.book.lock().unwrap().punch.supports(&self.id) {
            return Ok(());
        }
        match Message::parse(body)? {
            Message::Error(addr, code) => {
                self.reply(addr, Err(code));
            }
            Message::Connect(addr) => {
                if !self.reply(addr, Ok(())) && self.core.punches == Some(true) {
                    self.invite(addr);
                }
            }
            Message::Rendezvous(addr) => self.relay(addr),
        }
        Ok(())
    }

    // B 的响应必须匹配本次请求的连接与数字端点。绝不把 error 当作新的拨号指令。
    fn reply(&self, addr: SocketAddr, result: Reply) -> bool {
        let mut book = self.core.book.lock().unwrap();
        if let Some(tx) = book.punch.waiting.remove(&(self.id, addr)) {
            let _ = tx.reply.send(result);
            return true;
        }
        false
    }

    // C 默认拒绝被动邀请。即使显式开启也只能经普通候选调度、同 IP 限制和连接准入。
    fn invite(&self, addr: SocketAddr) {
        let settings = &self.core.settings;
        if !super::super::valid(addr) || !(settings.peer)(addr) {
            return;
        }
        let mut book = self.core.book.lock().unwrap();
        let Some(from) = book.live.get(&self.id).copied() else {
            return;
        };
        let key = (from.swarm, addr);
        if !reachable(from.remote, addr)
            || from.remote.is_ipv4() != addr.is_ipv4()
            || addr == from.local
            || (addr.ip() == from.local.ip()
                && settings.port.is_some_and(|p| p.get() == addr.port()))
            || book.connected(from.swarm, addr)
        {
            return;
        }
        let now = Instant::now();
        let state = &mut book.punch;
        state.offers.retain(|_, t| t.available(now));
        if state.offers.len() >= MAX_PENDING || state.offers.contains_key(&key) {
            return;
        }
        let Some(lane) = state.lanes.get_mut(&self.id).filter(|l| l.enabled()) else {
            return;
        };
        if lane.next_offer.is_some_and(|t| t > now) {
            return;
        }
        lane.next_offer = Some(now + Duration::from_secs(10));
        let round = NEXT.fetch_add(1, Ordering::Relaxed);
        state.offers.insert(
            key,
            Invitation {
                valid: lane.valid.clone(),
                via: self.id,
                round,
                until: now + INVITE,
                used: Arc::default(),
            },
        );
        drop(book);
        bt_log!(
            "punch.connect task={} round={round} role=target via={:?}",
            self.core.task.1,
            self.id
        );
        self.core.changed.send_replace(());
    }

    fn relay(&self, addr: SocketAddr) {
        let source = {
            let mut book = self.core.book.lock().unwrap();
            let Some(lane) = book.punch.lanes.get_mut(&self.id).filter(|l| l.enabled()) else {
                return;
            };
            let now = Instant::now();
            if lane.next_relay.is_some_and(|t| t > now) {
                return;
            }
            lane.next_relay = Some(now + Duration::from_secs(1));
            let Some(source) = book.live.get(&self.id) else {
                return;
            };
            source.remote
        };
        // 先检查公开策略，避免错误码泄露不允许公开的邻居是否在线、是否支持扩展。
        let target = if (self.core.settings.forward)(source, addr) {
            self.core.book.lock().unwrap().pair(self.id, addr)
        } else {
            Err(2)
        };
        let result = target.and_then(|(id, a, c)| {
            let a_addr = a.observed().ok_or(3u32)?;
            let settings = &self.core.settings;
            if a_addr.is_ipv4() != addr.is_ipv4()
                || !reachable(a.remote, addr)
                || !reachable(c.remote, a_addr)
                || !(settings.peer)(addr)
                || !(settings.peer)(a_addr)
                || !(settings.forward)(c.remote, a_addr)
            {
                return Err(2);
            }
            // 两条发送队列都预留成功后再投递。策略在锁外执行，回到锁内复核两端。
            let book = self.core.book.lock().unwrap();
            let (current, from, _) = book.pair(self.id, addr)?;
            if current != id || from.observed() != Some(a_addr) {
                return Err(2);
            }
            let initiator = &book.punch.lanes[&self.id];
            let destination = &book.punch.lanes[&id];
            let left = initiator.tx.try_reserve().map_err(|_| 2u32)?;
            let right = destination.tx.try_reserve().map_err(|_| 2u32)?;
            right.send(destination.frame(Message::Connect(a_addr), &initiator.valid));
            left.send(initiator.frame(Message::Connect(addr), &destination.valid));
            Ok(())
        });
        if let Err(code) = result {
            let book = self.core.book.lock().unwrap();
            if let Some(lane) = book.punch.lanes.get(&self.id).filter(|l| l.enabled()) {
                let _ = lane
                    .tx
                    .try_send(lane.frame(Message::Error(addr, code), &lane.valid));
            }
        }
        bt_log!(
            "punch.relay task={} from={:?} result={result:?}",
            self.core.task.1,
            self.id
        );
    }
}

impl Contact {
    /// µTP 使用观察到的 UDP 映射。TCP 入站连接不能把临时源端口当成监听端口。
    pub(in crate::bt::pex) fn observed(&self) -> Option<SocketAddr> {
        if self.utp {
            Some(self.remote)
        } else {
            self.endpoint()
        }
    }
}

impl Book {
    fn pair(
        &self,
        from: ConnectionId,
        addr: SocketAddr,
    ) -> std::result::Result<(ConnectionId, Contact, Contact), u32> {
        let a = *self.live.get(&from).ok_or(2u32)?;
        if !self.punch.supports(&from) {
            return Err(3);
        }
        if !super::super::valid(addr) {
            return Err(1);
        }
        if addr == a.local {
            return Err(4);
        }
        if addr == a.remote || a.observed() == Some(addr) {
            return Err(1);
        }
        let (&id, &c) = self
            .live
            .iter()
            .find(|(id, c)| {
                **id != from
                    && c.swarm == a.swarm
                    && c.identity != a.identity
                    && c.observed() == Some(addr)
            })
            .ok_or(2u32)?;
        if !self.punch.supports(&id) {
            return Err(3);
        }
        Ok((id, a, c))
    }
}
