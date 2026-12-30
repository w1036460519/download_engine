//! 运行期的超时预算和调度时间，暂停时清空。
use std::{num::NonZeroU32, time::Duration};

#[derive(Default, Clone, Copy, Debug, PartialEq, Eq)]
pub(crate) struct AdaptiveTimeout {
    last_success_ms: Option<NonZeroU32>,
    timeout_count: u8,
}

/// 一个地址的连接和业务超时独立增长。所有调度限制共用一个单调时钟截止时间。
#[derive(Default, Clone, Copy, Debug, PartialEq, Eq)]
pub(crate) struct PeerTiming {
    connect_timeouts: u8,
    // 异常按所处阶段累计，单位秒。与超时预算、满池淘汰无关。
    connect_error_secs: u16,
    request_error_secs: u16,
    request: AdaptiveTimeout,
    next_schedule_at: Option<Deadline>,
}
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
enum Deadline {
    /// 仅限直连。已授权的协调邀请可以提前尝试一次。
    Direct(tokio::time::Instant),
    All(tokio::time::Instant),
}
impl PeerTiming {
    const RETRY_STEP: u16 = 10;
    const RETRY_MAX: u16 = 600;

    pub fn next(self, invited: bool) -> Option<tokio::time::Instant> {
        match self.next_schedule_at? {
            Deadline::Direct(_) if invited => None,
            Deadline::Direct(t) | Deadline::All(t) => Some(t),
        }
    }
    pub fn allow_invitation(&mut self) {
        self.next_schedule_at = self.next(false).map(Deadline::Direct);
    }
    pub fn connected(&mut self) {
        self.connect_timeouts = 0;
        self.connect_error_secs = 0;
        if matches!(self.next_schedule_at, Some(Deadline::Direct(_))) {
            self.next_schedule_at = None;
        }
    }
    pub fn success(&mut self, elapsed: Duration) {
        self.request_error_secs = 0;
        self.request.success(elapsed)
    }
    pub fn counts(self) -> [u8; 2] {
        [self.connect_timeouts, self.request.timeout_count]
    }
    pub fn budget(self, op: Operation) -> Duration {
        match op {
            Operation::Connect | Operation::Handshake => AdaptiveTimeout {
                timeout_count: self.connect_timeouts,
                ..Default::default()
            }
            .budget(op),
            _ => self.request.budget(op),
        }
    }
    pub fn defer(&mut self, until: tokio::time::Instant) {
        self.next_schedule_at = Some(Deadline::All(
            self.next(false).map_or(until, |t| t.max(until)),
        ));
    }
    pub fn timeout(&mut self, now: tokio::time::Instant, connecting: bool) {
        let count = if connecting {
            self.connect_timeouts = self.connect_timeouts.saturating_add(1);
            self.connect_timeouts
        } else {
            self.request.timed_out();
            self.request.timeout_count
        };
        // 第五次仍等 40 秒，第六次起每次增加 10 秒。
        let steps = u16::from(count) - u16::from(count >= 5);
        let seconds = (Self::RETRY_STEP * steps).min(Self::RETRY_MAX);
        self.defer(now + Duration::from_secs(seconds.into()));
    }

    pub fn error(&mut self, now: tokio::time::Instant, connecting: bool, minimum_secs: u16) {
        let previous = if connecting {
            &mut self.connect_error_secs
        } else {
            &mut self.request_error_secs
        };
        let seconds = (*previous + Self::RETRY_STEP)
            .max(minimum_secs)
            .min(Self::RETRY_MAX);
        *previous = seconds;
        self.defer(now + Duration::from_secs(seconds.into()));
    }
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
        self.timeout_count = self.timeout_count.saturating_add(1);
    }
    pub fn budget(self, op: Operation) -> Duration {
        use Operation::*;
        let i = self.timeout_count.min(4) as usize;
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

    #[test]
    fn peer_delay_grows_after_five_without_growing_the_wire_budget() {
        for connecting in [true, false] {
            let mut t = PeerTiming::default();
            let mut now = tokio::time::Instant::now();
            for n in 1..=300 {
                t.timeout(now, connecting);
                let expected = match n {
                    1..=4 => n * 10,
                    5..=60 => (n - 1) * 10,
                    _ => 600,
                };
                now += Duration::from_secs(expected);
                assert_eq!(t.next(false), Some(now), "attempt {n}");
                if n >= 5 {
                    assert_eq!(t.budget(Connect).as_secs(), if connecting { 12 } else { 2 });
                    assert_eq!(t.budget(Block).as_secs(), if connecting { 6 } else { 60 });
                }
            }
            if connecting {
                t.connected()
            } else {
                t.success(Duration::from_secs(1))
            }
            t.timeout(now, connecting);
            assert_eq!(t.next(false), Some(now + Duration::from_secs(10)));
        }
    }
}
