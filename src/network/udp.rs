//! BT DHT 和 Kad2 各自维护入站频率及本地背压记录，使用相同的有界规则。
use futures_util::FutureExt;
use std::{
    collections::HashMap,
    net::SocketAddrV4,
    sync::atomic::{AtomicU64, Ordering},
    time::Duration,
};
use tokio::time::Instant;

// 只有一个接收循环。奇数代表正在等本机额度，偶数代表已经恢复。
// 请求发出到超时期间发生过停顿，就无法把丢包可靠地归因于对端。
#[derive(Default)]
pub(crate) struct Ingress(AtomicU64);
impl Ingress {
    pub fn dropped(&self) {
        self.0.fetch_add(2, Ordering::Release);
    }
    pub fn version(&self) -> u64 {
        self.0.load(Ordering::Acquire)
    }
    pub fn uninterrupted(&self, start: u64) -> bool {
        start.is_multiple_of(2) && self.version() == start
    }
    pub async fn observe<T>(&self, action: impl Future<Output = T>) -> T {
        let mut action = std::pin::pin!(action);
        if let Some(ready) = action.as_mut().now_or_never() {
            return ready;
        }
        self.0.fetch_add(1, Ordering::AcqRel);
        let result = action.await;
        self.0.fetch_add(1, Ordering::Release);
        result
    }
}

// 按 IPv4 /24 限制入站查询。表满时不为新网段驱逐仍在限频窗口内的记录。
#[derive(Default)]
pub(crate) struct Inbound(HashMap<[u8; 3], (Instant, u32)>);
impl Inbound {
    pub fn admit(&mut self, addr: SocketAddrV4) -> bool {
        let [a, b, c, _] = addr.ip().octets();
        let key = [a, b, c];
        if self.0.len() >= 256 && !self.0.contains_key(&key) {
            self.0
                .retain(|_, (at, _)| at.elapsed() < Duration::from_secs(1));
            if self.0.len() >= 256 {
                return false;
            }
        }
        let (at, n) = self.0.entry(key).or_insert((Instant::now(), 0));
        if at.elapsed() >= Duration::from_secs(1) {
            *at = Instant::now();
            *n = 0;
        }
        if *n >= 16 {
            return false;
        }
        *n += 1;
        true
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[tokio::test(start_paused = true)]
    async fn active_subnets_keep_their_quota_until_the_window_expires() {
        let mut inbound = Inbound::default();
        for n in 0..256 {
            assert!(inbound.admit(format!("192.0.{n}.1:1234").parse().unwrap()));
        }
        let other = "198.51.100.1:4321".parse().unwrap();
        assert!(!inbound.admit(other));
        for port in 1..=15 {
            assert!(inbound.admit(format!("192.0.2.8:{port}").parse().unwrap()));
        }
        let same = "192.0.2.9:5678".parse().unwrap();
        assert!(!inbound.admit(same));
        tokio::time::advance(Duration::from_secs(1)).await;
        assert!(inbound.admit(other));
        assert!(inbound.admit(same));
    }
}
