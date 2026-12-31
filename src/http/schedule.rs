//! 每次传输只由一个分片调度循环扣减预算。请求与任务外层共用本任务剩余次数。
use super::HttpError;
use crate::network::{Failure, NetworkError};
use std::{
    io::ErrorKind,
    sync::atomic::{AtomicU8, Ordering},
    time::Duration,
};
use tokio::time::Instant;

#[derive(Clone, Copy, Debug)]
pub struct RetryPolicy {
    /// 首次请求以外允许的自动重试数。零表示首次传输失败后不重试。
    pub max_retries: u8,
    pub initial_delay: Duration,
    /// 本地退避上限。服务器指定更长等待时，停止自动重试并保留错误。
    pub max_delay: Duration,
    /// 每轮驱动独立的总时限。协议的空闲超时另行生效。
    pub attempt_timeout: Duration,
}

impl RetryPolicy {
    // 以 HTTP 自己的 initial_delay 为步长，第五次保持第四档，之后线性增长。
    pub(crate) fn delay(self, previous: u8) -> Duration {
        let n = u32::from(previous) + 1;
        self.initial_delay
            .saturating_mul(n - u32::from(n >= 5))
            .min(self.max_delay)
    }
}

impl HttpError {
    pub(crate) fn transport_interrupted(self) -> bool {
        matches!(
            self,
            Self::Timeout
                | Self::Incomplete
                | Self::Network(NetworkError::Failed(
                    Failure::Timeout | Failure::Unreachable | Failure::Refused
                ))
                | Self::Io(
                    ErrorKind::ConnectionReset
                        | ErrorKind::ConnectionAborted
                        | ErrorKind::BrokenPipe
                        | ErrorKind::ConnectionRefused
                        | ErrorKind::NotConnected
                        | ErrorKind::UnexpectedEof
                        | ErrorKind::NetworkUnreachable
                        | ErrorKind::HostUnreachable
                )
        )
    }
}

pub(crate) struct Attempt {
    pub deadline: Instant,
    policy: Option<RetryPolicy>,
    spent: AtomicU8,
}
impl Attempt {
    pub(crate) fn new(deadline: Instant, policy: Option<RetryPolicy>, spent: u8) -> Self {
        Self {
            deadline,
            policy,
            spent: AtomicU8::new(spent),
        }
    }
    pub(crate) fn spent(&self) -> u8 {
        self.spent.load(Ordering::Relaxed)
    }
    pub(super) fn retry_at(&self, reason: HttpError, failures: u8) -> Option<Instant> {
        let policy = self.policy?;
        let now = Instant::now();
        if let HttpError::Network(NetworkError::RetryAt(at)) = reason {
            return Some(at.max(now.checked_add(policy.initial_delay)?));
        }
        if !reason.transport_interrupted() || self.spent() >= policy.max_retries {
            return None;
        }
        now.checked_add(policy.delay(failures))
    }
    pub(super) fn charge(&self) -> bool {
        let Some(policy) = self.policy else {
            return false;
        };
        self.spent
            .try_update(Ordering::Relaxed, Ordering::Relaxed, |n| {
                (n < policy.max_retries).then(|| n + 1)
            })
            .is_ok()
    }
    pub(super) fn idle(&self, configured: Duration, failures: u8) -> Duration {
        if self.policy.is_none() {
            return configured;
        }
        configured.min(Duration::from_secs(
            [10, 15, 30, 45, 90][usize::from(failures.min(4))],
        ))
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn range_retries_respect_task_budget_and_do_not_override_server_waits() {
        let policy = RetryPolicy {
            max_retries: 2,
            initial_delay: Duration::from_secs(1),
            max_delay: Duration::from_secs(6),
            attempt_timeout: Duration::from_secs(60),
        };
        let round = Attempt::new(Instant::now() + policy.attempt_timeout, Some(policy), 1);
        for (i, secs) in [1, 2, 3, 4, 4, 5, 6, 6].into_iter().enumerate() {
            assert_eq!(policy.delay(i as u8), Duration::from_secs(secs));
        }
        assert!(round.retry_at(HttpError::Incomplete, 0).is_some());
        for e in [
            HttpError::Status(429),
            HttpError::RetryAfter {
                status: 503,
                delay: Duration::from_secs(5),
            },
            HttpError::Range,
            HttpError::Cancelled,
        ] {
            assert!(round.retry_at(e, 0).is_none());
        }
        assert!(round.charge());
        assert!(!round.charge());
        assert!(round.retry_at(HttpError::Timeout, 1).is_none());
        let until = Instant::now() + Duration::from_secs(5);
        assert_eq!(
            round.retry_at(HttpError::Network(NetworkError::RetryAt(until)), 0),
            Some(until)
        );
        assert_eq!(round.spent(), policy.max_retries);
    }
}
