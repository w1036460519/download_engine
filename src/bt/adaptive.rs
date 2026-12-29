//! 只保存当前运行期的最近成功样本。退避和恢复记录独立维护。
use std::{num::NonZeroU32, time::Duration};

#[derive(Default, Clone, Copy, Debug, PartialEq, Eq)]
pub(crate) struct AdaptiveTimeout {
    last_success_ms: Option<NonZeroU32>,
    timeout_count: u8,
}

#[derive(Clone, Copy)]
pub(crate) enum Operation {
    Dns,
    Http,
    Udp,
    Connect,
    Handshake,
    Metadata,
    Block,
    Read,
}

impl AdaptiveTimeout {
    pub fn success(&mut self, elapsed: Duration) {
        self.last_success_ms =
            NonZeroU32::new(elapsed.as_millis().clamp(1, u32::MAX as u128) as u32);
        self.timeout_count = 0;
    }
    pub fn timed_out(&mut self) {
        self.timeout_count = (self.timeout_count + 1).min(4);
    }
    pub fn budget(self, op: Operation) -> Duration {
        use Operation::*;
        let i = self.timeout_count as usize;
        // 建连和握手没有可比的业务响应样本。
        let (levels, floor) = match op {
            Dns | Connect => return Duration::from_secs([2, 3, 5, 8, 12][i]),
            Handshake => return Duration::from_secs([3, 5, 8, 12, 20][i]),
            Http => ([3, 5, 8, 12, 20], 3),
            Udp => ([4, 6, 10, 16, 30], 4),
            Metadata => ([4, 6, 10, 15, 30], 4),
            Block => ([6, 10, 15, 30, 60], 4),
            Read => ([10, 15, 30, 45, 90], 10),
        };
        let Some(ms) = self.last_success_ms else {
            return Duration::from_secs(levels[i]);
        };
        let base = (u64::from(ms.get()) * 3 + 1000).max(floor * 1000);
        Duration::from_millis((base * [2, 3, 4, 6, 8][i] / 2).min(levels[4] * 1000))
    }
}

#[cfg(test)]
mod tests {
    use super::{Operation::*, *};
    #[test]
    fn cold_and_warm_limits() {
        let mut t = AdaptiveTimeout::default();
        for n in [6, 10, 15, 30, 60, 60] {
            assert_eq!(t.budget(Block).as_secs(), n);
            t.timed_out()
        }
        t.success(Duration::from_millis(5506));
        assert_eq!(t.budget(Block).as_millis(), 17518);
        assert_eq!(t.budget(Connect).as_secs(), 2);
        t.timed_out();
        assert_eq!(t.budget(Block).as_millis(), 26277);
        assert_eq!(t.budget(Http).as_secs(), 20);
        t.success(Duration::ZERO);
        for n in [4, 6, 8, 12, 16] {
            assert_eq!(t.budget(Block).as_secs(), n);
            t.timed_out()
        }
        t.success(Duration::MAX);
        for (op, n) in [
            (Http, 20),
            (Udp, 30),
            (Metadata, 30),
            (Block, 60),
            (Read, 90),
            (Dns, 2),
            (Handshake, 3),
        ] {
            assert_eq!(t.budget(op).as_secs(), n)
        }
    }
}
