//! ED2K 独立的连接、正文超时和重试时钟。远端的队列排名及重询期限由 queue 管理。
use super::{Ed2kError, Result};
use crate::{
    Error,
    network::{Failure, NetworkError},
};
use std::time::Duration;
use tokio::time::Instant;

#[derive(Default, Clone, Copy)]
struct Failures {
    timeouts: u8,
    error_secs: u16,
}

#[derive(Default, Clone, Copy)]
pub(crate) struct Timing {
    pub next: Option<Instant>,
    connected: bool,
    connect: Failures,
    request: Failures,
    last_block_ms: Option<u32>,
}

// 显式 API 的截止时间覆盖整个调用。调度器发起的传输按有效进展续期。
pub(crate) struct Budget<'a> {
    pub deadline: Instant,
    pub(super) session: Option<Duration>,
    pub(super) timing: Option<&'a mut Timing>,
}
impl From<Instant> for Budget<'_> {
    fn from(deadline: Instant) -> Self {
        Self {
            deadline,
            session: None,
            timing: None,
        }
    }
}
impl Budget<'_> {
    pub fn renew(&mut self) {
        if let Some(ttl) = self.session {
            self.deadline = Instant::now() + ttl;
        }
    }
    pub fn idle(&self, max: Duration) -> Duration {
        self.timing
            .as_ref()
            .map_or(max, |t| t.block_budget().min(max))
    }
}
impl Timing {
    pub fn begin(&mut self, ttl: Duration) -> Budget<'_> {
        self.connected = false;
        self.next = None;
        Budget {
            deadline: Instant::now() + ttl,
            session: Some(ttl),
            timing: Some(self),
        }
    }
    pub(super) fn connected(&mut self) {
        self.connected = true;
        self.connect = Failures::default();
    }
    pub(super) fn received(&mut self, elapsed: Duration) {
        self.request = Failures::default();
        self.last_block_ms = Some(elapsed.as_millis().clamp(1, u32::MAX as u128) as u32);
    }
    pub(super) fn connect_budget(&self) -> Duration {
        Duration::from_secs([3, 5, 8, 12, 20][usize::from(self.connect.timeouts.min(4))])
    }
    fn block_budget(&self) -> Duration {
        let i = usize::from(self.request.timeouts.min(4));
        let Some(ms) = self.last_block_ms else {
            return Duration::from_secs([6, 10, 15, 30, 60][i]);
        };
        let base = (u64::from(ms) * 3 + 1000).max(4000);
        Duration::from_millis((base * [2, 3, 4, 6, 8][i] / 2).min(60000))
    }
    pub fn finish(&mut self, result: Result<()>, now: Instant, minimum: Duration) {
        let failures = if self.connected {
            &mut self.request
        } else {
            &mut self.connect
        };
        let delay = match result {
            Err(Ed2kError::Network(NetworkError::RetryAt(at))) => {
                self.next = Some(at.max(now + Duration::from_millis(200)));
                return;
            }
            Err(
                Ed2kError::Network(NetworkError::Capacity | NetworkError::Stale)
                | Ed2kError::Kernel(Error::Busy | Error::Blocked | Error::Draining)
                | Ed2kError::Cancelled,
            ) => Duration::from_millis(500),
            Err(
                Ed2kError::Timeout | Ed2kError::Network(NetworkError::Failed(Failure::Timeout)),
            ) => {
                failures.timeouts = failures.timeouts.saturating_add(1);
                let n = u64::from(failures.timeouts);
                Duration::from_secs(((n - u64::from(n >= 5)) * 10).min(600)).max(minimum)
            }
            Err(e) => {
                let floor = if matches!(
                    e,
                    Ed2kError::Handshake
                        | Ed2kError::Wire
                        | Ed2kError::Integrity(_)
                        | Ed2kError::HashSet
                        | Ed2kError::Compression
                ) {
                    300
                } else {
                    0
                };
                failures.error_secs = (failures.error_secs + 10).clamp(floor, 600);
                Duration::from_secs(u64::from(failures.error_secs)).max(minimum)
            }
            Ok(()) => minimum,
        };
        self.next = Some(now + delay);
    }
}
#[cfg(test)]
mod tests {
    use super::*;
    #[test]
    fn peer_timeout_stages_and_capacity_have_separate_effects() {
        let mut t = Timing::default();
        let now = Instant::now();
        for secs in [10, 20, 30, 40, 40, 50] {
            t.finish(Err(Ed2kError::Timeout), now, Duration::ZERO);
            assert_eq!(t.next, Some(now + Duration::from_secs(secs)));
        }
        t.connected();
        assert_eq!(t.connect_budget(), Duration::from_secs(3));
        t.finish(Err(Ed2kError::Kernel(Error::Busy)), now, Duration::ZERO);
        assert_eq!(t.block_budget(), Duration::from_secs(6));
        t.finish(Err(Ed2kError::Timeout), now, Duration::ZERO);
        assert_eq!(t.block_budget(), Duration::from_secs(10));
        t.received(Duration::from_secs(2));
        assert_eq!(t.block_budget(), Duration::from_secs(7));
        assert_eq!(t.request.timeouts, 0);
    }
}
