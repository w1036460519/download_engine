//! 三种角色共享扩展编号，但请求、应答和邀请分别校验。禁止把会合当作任意地址拨号入口。
use super::*;
use crate::bt::pex::{Settings, book::Contact};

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
        if let std::collections::hash_map::Entry::Occupied(entry) =
            book.punch.waiting.entry((self.id, addr))
        {
            // 排队阶段的同地址报文不能确认尚未写出的请求，也不能转成被动邀请。
            if entry.get().dispatch.was_sent() {
                let tx = entry.remove();
                let _ = tx.reply.send(result);
            }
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
            || from.is_local(addr, settings)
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
                downloading: false,
                valid: lane.valid.clone(),
                via: self.id,
                round,
                until: now + INVITE,
                used: Arc::default(),
            },
        );
        drop(book);
        self.core.quality.record(|s| s.invitations += 1);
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
        let settings = &self.core.settings;
        let target = if (settings.forward)(source, addr) {
            self.core.book.lock().unwrap().pair(self.id, addr, settings)
        } else {
            Err(2)
        };
        let result = target.and_then(|(id, a, c)| {
            // B 看不到 A 的 UDP 映射时，不能把 TCP 临时源端口发给 C。
            // 仅本机日志能确定这个前提缺失，第三方返回的错误码单独按原值记录。
            let Some(a_addr) = a.observed() else {
                self.core.quality.record(|s| s.relay.missing_endpoint += 1);
                bt_log!(
                    "punch.unavailable task={} from={:?} reason=missing_initiator_endpoint",
                    self.core.task.1,
                    self.id
                );
                return Err(2);
            };
            if a_addr.is_ipv4() != addr.is_ipv4()
                || a.is_local(a_addr, settings)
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
            let (current, from, _) = book.pair(self.id, addr, settings)?;
            if current != id || from.observed() != Some(a_addr) {
                return Err(2);
            }
            let initiator = &book.punch.lanes[&self.id];
            let destination = &book.punch.lanes[&id];
            let left = initiator.tx.try_reserve().map_err(|_| 2u32)?;
            let right = destination.tx.try_reserve().map_err(|_| 2u32)?;
            right.send(destination.frame(Message::Connect(a_addr), initiator.relay_token()));
            left.send(initiator.frame(Message::Connect(addr), destination.relay_token()));
            Ok(())
        });
        self.core.quality.record(|s| {
            if result.is_ok() {
                s.relay.queued += 1;
            } else {
                s.relay.rejected += 1;
            }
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

    /// µTP 已确认 UDP 映射，主动拨号确认了 TCP 监听地址，入站 TCP 只能依赖自报端口。
    fn endpoint_rank(&self) -> u8 {
        if self.utp {
            2
        } else {
            u8::from(!self.incoming)
        }
    }
}

impl Book {
    /// 同一 NAT 下不同客户端可能同时声明相同的 p。先匹配端点，再判定是否支持打洞。
    /// 同等可信的不同身份无法区分，不能按散列表顺序选择一个，也不能降级到其他身份。
    pub(super) fn relay_contact(
        &self,
        swarm: Swarm,
        addr: SocketAddr,
    ) -> Option<(ConnectionId, Contact)> {
        let mut candidates = self
            .live
            .iter()
            .filter(|(_, c)| c.swarm == swarm && c.observed() == Some(addr));
        let (&id, &target) = candidates
            .clone()
            .max_by_key(|(id, c)| (c.endpoint_rank(), self.punch.supports(id)))?;
        if candidates.any(|(_, c)| {
            c.endpoint_rank() == target.endpoint_rank() && c.identity != target.identity
        }) {
            return None;
        }
        Some((id, target))
    }

    fn pair(
        &self,
        from: ConnectionId,
        addr: SocketAddr,
        settings: &Settings,
    ) -> std::result::Result<(ConnectionId, Contact, Contact), u32> {
        let a = *self.live.get(&from).ok_or(2u32)?;
        if !self.punch.supports(&from) {
            return Err(3);
        }
        if !super::super::valid(addr) {
            return Err(1);
        }
        if a.is_local(addr, settings) {
            return Err(4);
        }
        if addr == a.remote || a.observed() == Some(addr) {
            return Err(1);
        }
        // 反向送给 C 的 A 地址也必须归属明确。
        if let Some(origin) = a.observed()
            && self
                .relay_contact(a.swarm, origin)
                .is_none_or(|(_, peer)| peer.identity != a.identity)
        {
            return Err(2);
        }
        let (id, c) = self.relay_contact(a.swarm, addr).ok_or(2u32)?;
        if c.identity == a.identity {
            return Err(2);
        }
        if !self.punch.supports(&id) {
            return Err(3);
        }
        Ok((id, a, c))
    }
}
