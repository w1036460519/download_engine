//! BEP 55 只改变已由上层获准的单次 µTP 拨号。无须启动共享入站监听器。
#[cfg(test)]
mod tests;
use super::{Arrival, Endpoint, Key, Kind, Route, Router, Stream, stream::Pipe};
use std::{collections::HashMap, io, net::SocketAddr, sync::Arc};

pub(super) enum Open {
    Dial,
    Incoming(Arrival),
    Punch,
}

/// 同一把锁保护正式接收编号和临时引荐目标。临时表最多每个在途打洞拨号一项。
#[derive(Default)]
pub(super) struct Routes {
    pub live: HashMap<Key, Route>,
    pub crossing: HashMap<SocketAddr, u16>,
}

impl Routes {
    pub fn destination(&self, key: Key, kind: Kind) -> Option<Route> {
        // 已存在的路由优先。只有来源 IP、端口完全匹配的 SYN 能交给等待中的拨号。
        if let Some(route) = self.live.get(&key) {
            return Some(route.clone());
        }
        if kind != Kind::Syn {
            return None;
        }
        let id = *self.crossing.get(&key.0)?;
        self.live.get(&(key.0, id)).cloned()
    }
}

impl Endpoint {
    /// 仅用于 BT 调度器已核实引荐关系并收到 CONNECT 的目标。
    /// 跟普通拨号一样，实际握手须等到 Stream::start 才能发包。
    pub(crate) fn punch(&self, address: SocketAddr) -> io::Result<Stream> {
        let router = self.router().map_err(|_| io::ErrorKind::NotConnected)?;
        router.open(address, Open::Punch)
    }
}

/// 保留到 SYN 握手结束。取消 future、超时或尚未启动就撤销时均移除临时匹配。
pub(super) struct Punch {
    router: Arc<Router>,
    key: Key,
    pub sequence: u16,
}

impl Punch {
    pub fn reserve(router: &Arc<Router>, routes: &mut Routes, key: Key) -> io::Result<Self> {
        let sequence = getrandom::u32().map_err(|_| io::ErrorKind::Other)? as u16;
        routes.crossing.insert(key.0, key.1);
        Ok(Self {
            router: router.clone(),
            key,
            sequence,
        })
    }

    /// 本端的 SYN 始终提供接收窗口。对采用零窗口 SYN 的实现（如 libtorrent），
    /// 优先应答其出站连接，避免双方因各自的重复连接裁决保留了不同的流。
    /// 两端都有窗口时按线上编号和序号裁决，不依赖经 NAT 改写的端口。
    pub fn prefer_remote(&self, syn: &Arrival) -> bool {
        syn.packet.window == 0 || (syn.packet.id, syn.packet.seq) < (self.key.1, self.sequence)
    }

    /// 转为应答方时沿用原来的队列和物理连接许可，不再申请入站名额。
    /// 不覆盖其它会话或尚在等待重复 FIN 的收尾记录。
    pub fn adopt(&mut self, pipe: &Pipe, syn: &Arrival) -> io::Result<Key> {
        let target = (self.key.0, syn.packet.id.wrapping_add(1));
        let mut routes = self.router.routes.lock().unwrap();
        if (target != self.key && routes.live.contains_key(&target))
            || self.router.recent(target, syn.generation).is_some()
        {
            return Err(io::ErrorKind::AddrInUse.into());
        }
        let route = routes
            .live
            .remove(&self.key)
            .ok_or(io::ErrorKind::Interrupted)?;
        // 旧编号从现在起能被其他连接复用，两张表必须同步切换。
        routes.live.insert(target, route);
        routes.crossing.insert(target.0, target.1);
        self.key = target;
        pipe.crossed.set(target.1).expect("一次握手只选择一次方向");
        Ok(target)
    }
}

impl Drop for Punch {
    fn drop(&mut self) {
        let mut routes = self.router.routes.lock().unwrap();
        if routes.crossing.get(&self.key.0) == Some(&self.key.1) {
            routes.crossing.remove(&self.key.0);
        }
    }
}
