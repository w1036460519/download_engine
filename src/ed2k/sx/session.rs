//! 同一连接最多保留一笔在途来源请求。对端自报用户只用于排除回送和检查后续握手。
use super::{wire::Format, *};
use crate::ed2k::{
    hello::Capabilities,
    wire::{Frame, packet},
};
use crate::network::direct::{Link, Writer};
use crate::{Direction, Share};

pub(in crate::ed2k) struct Session {
    access: Arc<Access>,                // 只使用 Hello 协商时对应的授权
    addr: Addr,                         // 实际 TCP 对端
    pending: Option<(Format, Instant)>, // 应答必须在同连接、同文件、同操作码下匹配
    live: Option<Arc<Item>>,            // 仅在实际同意上传后进入转发集合
    local: Option<Addr>,                // 本机接口和声明端口，排除对方回送
}

impl Session {
    pub(super) fn new(access: Arc<Access>, addr: Addr) -> Self {
        Self {
            access,
            addr,
            pending: None,
            live: None,
            local: None,
        }
    }
    pub fn connected(&mut self, local: SocketAddr) {
        if let SocketAddr::V4(addr) = local {
            self.local = Some(Addr::new(*addr.ip(), self.access.port.get()));
        }
    }
    pub fn active(&self, source: Source, caps: Capabilities) {
        if self.access.stop.is_cancelled() || caps.tcp_port != self.addr.port() {
            return;
        }
        if let Some(item) = &self.live {
            let mut idx = self.access.index.lock().unwrap();
            idx.live.retain(|_, v| v.strong_count() > 0);
            if idx.live.len() < MAX_SOURCES {
                idx.live.insert(source, Arc::downgrade(item));
            }
        }
    }
    pub fn withdraw(&self, source: Source) {
        self.access.index.lock().unwrap().live.remove(&source);
    }

    pub async fn request(
        &mut self,
        task: &Task,
        caps: Capabilities,
        link: &Link,
        writer: &Writer,
    ) -> Result<()> {
        if link.direction != Direction::Download || !self.access.accepts(self.addr) {
            return Ok(());
        }
        self.live = Some(Arc::new(Item {
            addr: self.addr,
            user: Some(caps.user),
            crypt: caps.crypt,
        }));
        let Some(format) = Format::choose(caps) else {
            return Ok(());
        };
        {
            let mut next = task.exchange().next.lock().unwrap();
            let now = Instant::now();
            if next.is_some_and(|t| t > now) || !task.h.ed2k.pacing.claim(self.addr, false) {
                return Ok(());
            }
            *next = Some(now + PER_FILE);
        }
        let (op, data) = format.request(task.file.hash);
        if writer
            .optional_control(
                &packet(op, &data, 0),
                &self.access.stop,
                link.main.cancelled(),
                || !link.main.is_cancelled() && self.access.accepts(self.addr),
            )
            .await?
        {
            self.pending = Some((format, Instant::now() + Duration::from_secs(60)));
        }
        Ok(())
    }

    pub fn receive(&mut self, task: &Task, caps: Capabilities, link: &Link, frame: &Frame) {
        let Some((format, until)) = self.pending else {
            return;
        };
        if until <= Instant::now() || !self.access.accepts(self.addr) {
            return;
        }
        let Ok(items) = format.parse(frame, task.file.hash) else {
            return;
        };
        self.pending = None;
        let Ok((_, limit)) = task.h.network().peer_candidates(Protocol::Ed2k) else {
            return;
        };
        let Ok(grant) = link.main.ed2k_hints() else {
            return;
        };
        let max = limit.min(MAX_SOURCES);
        let items: Vec<_> = items
            .into_iter()
            .filter(|i| {
                i.addr != self.addr
                    && Some(i.addr) != self.local
                    && i.user != Some(caps.user)
                    && i.user != Some(self.access.user)
                    && ipv4_scope(*i.addr.ip()) == ipv4_scope(*self.addr.ip())
                    && self.access.accepts(i.addr)
            })
            .take(MAX_REPLY.min(max.div_ceil(2)))
            .collect();
        let mut idx = self.access.index.lock().unwrap();
        let now = Instant::now();
        idx.leads
            .retain(|p| p.until > now && !p.grant.is_cancelled());
        let previous = idx.leads.len();
        for item in items {
            if idx.leads.len() >= max {
                break;
            }
            if idx.leads.iter().any(|l| {
                l.item.addr == item.addr || (item.user.is_some() && item.user == l.item.user)
            }) {
                continue;
            }
            idx.leads.push(Lead {
                item,
                reporter: self.addr,
                grant: grant.clone(),
                until: now + LIFETIME,
            });
        }
        if idx.leads.len() != previous {
            drop(idx);
            task.sources_changed();
        }
    }

    pub async fn reply(
        &self,
        task: &Task,
        caps: Capabilities,
        link: &Link,
        frame: &Frame,
        writer: &Writer,
    ) -> Result<()> {
        let Some(format) = Format::requested(frame, caps, task.file.hash) else {
            return Ok(());
        };
        let Some(up) = link.upload() else {
            return Ok(());
        };
        // 入站连接的临时源端口会变化。按声明的监听端口限频，避免重连绕过间隔。
        let requester = Addr::new(*self.addr.ip(), caps.tcp_port);
        if !self.access.accepts(self.addr)
            || !self.access.accepts(requester)
            || up.is_cancelled()
            || !task.h.ed2k.pacing.claim(requester, true)
            || !matches!(
                task.h.snapshot(task.id).await?.task.share,
                Share::Serving | Share::Available
            )
        {
            return Ok(());
        }
        // 外部地址策略可访问内核。先释放索引锁，再筛选，再在写锁与控制令牌就绪后检查存活性。
        let snapshot: Vec<_> = self
            .access
            .index
            .lock()
            .unwrap()
            .live
            .values()
            .cloned()
            .collect();
        let items: Vec<_> = snapshot
            .iter()
            .filter_map(Weak::upgrade)
            .map(|v| *v)
            .filter(|i| {
                i.addr != self.addr
                    && i.addr != requester
                    && i.user != Some(caps.user)
                    && ipv4_scope(*i.addr.ip()) == ipv4_scope(*self.addr.ip())
                    && self.access.accepts(i.addr)
            })
            .take(MAX_REPLY)
            .collect();
        let Some((op, data)) = format.answer(task.file.hash, &items) else {
            return Ok(());
        };
        writer
            .optional_control(
                &packet(op, &data, 0),
                &self.access.stop,
                up.cancelled(),
                || {
                    if up.is_cancelled()
                        || !self.access.accepts(self.addr)
                        || !self.access.accepts(requester)
                        || items.iter().any(|i| !self.access.accepts(i.addr))
                    {
                        return false;
                    }
                    let idx = self.access.index.lock().unwrap();
                    items.iter().all(|i| {
                        idx.live
                            .values()
                            .filter_map(Weak::upgrade)
                            .any(|v| v.addr == i.addr && v.user == i.user)
                    })
                },
            )
            .await?;
        Ok(())
    }
}
