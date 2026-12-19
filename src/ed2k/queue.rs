//! 远端队列按文件和实际 TCP 端点保存。排名变化不重置重询时间，连接断开不持有通道。
use super::{Hash, Result, Task, link::MAX_SOURCES};
mod udp;
use crate::network::{NetworkError, Source};
use std::{collections::HashMap, net::SocketAddr, sync::Mutex, time::Duration};
use tokio::time::Instant;
use tokio_util::sync::CancellationToken;
pub use udp::QueueReply;

pub(super) const INTERVAL: Duration = Duration::from_secs(15 * 60);
const LIFETIME: Duration = Duration::from_secs(60 * 60);

/// 远端报告的文件排队信息。与本机上传队列独立，本身不授予重连权限。
#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub struct QueuePosition {
    pub udp: Option<std::net::SocketAddrV4>, // 握手声明且具备重询能力的 UDP 端点
    pub address: SocketAddr,                 // 上次实际建立连接的地址
    pub user_hash: Hash,                     // 远端握手声明，仅用于后续匹配
    pub rank: Option<u32>,                   // 尚未收到排名时为空，零表示对端报告零排名
    pub retry_at: Instant,                   // 发出请求后最早允许的下次 TCP 重询
}

struct Entry {
    source: Option<Source>,   // TCP 仍连接时，不另行发 UDP 请求
    version: u8,              // 上次 Hello 声明的 UDP 布局
    udp_due: Instant,         // 独立于 TCP 的冷却时间
    position: QueuePosition,  // 同一来源最近一次排队报告
    grant: CancellationToken, // 暂停、删除、完成和换网均撤销
    epoch: u64,               // 只在同一网络保留限频
}

#[derive(Default)]
pub(super) struct Book(Mutex<HashMap<SocketAddr, Entry>>);

impl Book {
    pub fn check(&self, address: SocketAddr, epoch: u64) -> Result<()> {
        if let Some(e) = self.0.lock().unwrap().get(&address)
            && e.epoch == epoch
            && e.position.retry_at > Instant::now()
        {
            return Err(NetworkError::RetryAt(e.position.retry_at).into());
        }
        Ok(())
    }
    pub fn disconnect(&self, address: SocketAddr, source: Source) {
        if let Some(e) = self.0.lock().unwrap().get_mut(&address)
            && e.source == Some(source)
        {
            e.source = None;
        }
    }
    pub fn record(
        &self,
        position: QueuePosition,
        grant: CancellationToken,
        epoch: u64,
        source: Source,
        version: u8,
    ) {
        let mut entries = self.0.lock().unwrap();
        if entries.len() >= MAX_SOURCES && !entries.contains_key(&position.address) {
            let now = Instant::now();
            entries.retain(|_, e| e.epoch == epoch && e.position.retry_at > now);
            if entries.len() >= MAX_SOURCES {
                return;
            }
        }
        entries.insert(
            position.address,
            Entry {
                source: Some(source),
                version,
                udp_due: position.retry_at,
                position,
                grant,
                epoch,
            },
        );
    }
    pub fn leave(&self, address: SocketAddr) {
        self.0.lock().unwrap().remove(&address);
    }
    fn positions(&self) -> Vec<QueuePosition> {
        let now = Instant::now();
        let mut positions = Vec::new();
        self.0.lock().unwrap().retain(|_, e| {
            // 暂停等撤销立即隐藏排名，保留原 TCP 冷却，防止通过反复暂停绕过重询间隔。
            if e.grant.is_cancelled() {
                return e.position.retry_at > now;
            }
            if e.position.retry_at + LIFETIME <= now {
                return false;
            }
            positions.push(e.position);
            true
        });
        positions.sort_unstable_by_key(|e| (e.retry_at, e.address));
        positions
    }
}

impl Task {
    /// 返回本轮未过期的远端排队快照，包含暂时断线的来源。撤销授权后不返回旧排名。
    /// 重连仍须通过原渠道重新取得授权，到期前拨号返回 RetryAt。
    pub fn queue_positions(&self) -> Vec<QueuePosition> {
        self.queue().positions()
    }
}

pub(super) fn endpoint(
    address: SocketAddr,
    caps: super::hello::Capabilities,
) -> Option<std::net::SocketAddrV4> {
    let SocketAddr::V4(tcp) = address else {
        return None;
    };
    let udp = std::net::SocketAddrV4::new(*tcp.ip(), caps.udp_port);
    ((1..=4).contains(&caps.udp_version) && caps.crypt & 4 == 0 && super::sources::valid(udp))
        .then_some(udp)
}

#[cfg(test)]
mod tests {
    use super::*;

    #[tokio::test(start_paused = true)]
    async fn polling_drops_expired_ranks_but_keeps_the_cooldown_of_revoked_peers() {
        let book = Book::default();
        let retry_at = Instant::now() + INTERVAL;
        let revoked = CancellationToken::new();
        for port in 1..=128 {
            let address = SocketAddr::from(([127, 0, 0, 1], port));
            let entry = Entry {
                source: None,
                version: 4,
                position: QueuePosition {
                    address,
                    udp: None,
                    user_hash: [1; 16],
                    rank: Some(7),
                    retry_at,
                },
                udp_due: retry_at,
                grant: if port == 1 {
                    CancellationToken::new()
                } else {
                    revoked.clone()
                },
                epoch: 1,
            };
            book.0.lock().unwrap().insert(address, entry);
        }
        revoked.cancel();
        assert_eq!(book.positions().len(), 1);
        let endpoint = SocketAddr::from(([127, 0, 0, 1], 2));
        assert!(
            matches!(book.check(endpoint,1), Err(super::super::Ed2kError::Network(NetworkError::RetryAt(at))) if at == retry_at)
        );
        tokio::time::advance(INTERVAL).await;
        assert!(book.check(endpoint, 1).is_ok());
        assert_eq!(book.positions().len(), 1);
        assert_eq!(book.0.lock().unwrap().len(), 1);
        tokio::time::advance(LIFETIME).await;
        assert!(book.positions().is_empty());
        assert!(book.0.lock().unwrap().is_empty());
    }
}
