//! 调度只重试可恢复的 GET。永久错误保留给调用者，不通过重试改变代理、凭据或目标。
use super::HttpState;
use crate::{
    Error,
    http::{HttpError, retryable_status},
    network::{Failure, NetworkError},
};
use std::{io::ErrorKind, time::Duration};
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
    pub(super) fn validate(self) -> Result<(), Error> {
        let now = Instant::now();
        if self.initial_delay.is_zero()
            || self.initial_delay > self.max_delay
            || self.attempt_timeout.is_zero()
            || now.checked_add(self.max_delay).is_none()
            || now.checked_add(self.attempt_timeout).is_none()
        {
            return Err(Error::InvalidInput);
        }
        Ok(())
    }

    pub(super) fn after(self, error: HttpError, retries: &mut u8, now: Instant) -> HttpState {
        let wait = |until| HttpState::Waiting {
            until,
            reason: error,
        };
        let failed = HttpState::Failed(error);
        let Some(first) = now.checked_add(self.initial_delay) else {
            return failed;
        };
        let server = match error {
            // 调度资格由控制器重新判断，不把暂停、离线和资源暂缺计成网络失败。
            HttpError::Kernel(
                Error::Paused | Error::Completed | Error::Missing | Error::Deleting,
            )
            | HttpError::Network(NetworkError::Control(
                Error::Paused | Error::Missing | Error::Deleting,
            ))
            | HttpError::Cancelled => return HttpState::Queued,
            HttpError::Kernel(Error::Busy | Error::Draining | Error::Blocked)
            | HttpError::Network(NetworkError::Capacity | NetworkError::Control(Error::Busy))
            | HttpError::Io(ErrorKind::WouldBlock) => return wait(first),
            HttpError::Network(NetworkError::RetryAt(at)) => return wait(first.max(at)),
            HttpError::RetryAfter { status, delay }
                if retryable_status(status) && delay <= self.max_delay =>
            {
                delay
            }
            HttpError::Status(status) if retryable_status(status) => Duration::ZERO,
            HttpError::Timeout
            | HttpError::Incomplete
            | HttpError::Kernel(Error::TimedOut)
            | HttpError::Network(
                NetworkError::Stale
                | NetworkError::Failed(Failure::Timeout | Failure::Unreachable | Failure::Refused),
            )
            | HttpError::Io(
                ErrorKind::ConnectionReset
                | ErrorKind::ConnectionAborted
                | ErrorKind::BrokenPipe
                | ErrorKind::ConnectionRefused
                | ErrorKind::NotConnected
                | ErrorKind::UnexpectedEof
                | ErrorKind::NetworkUnreachable
                | ErrorKind::HostUnreachable,
            ) => Duration::ZERO,
            _ => return failed,
        };
        if *retries >= self.max_retries {
            return failed;
        }
        let mut delay = self.initial_delay;
        for _ in 0..*retries {
            delay = delay.saturating_mul(2).min(self.max_delay);
            if delay == self.max_delay {
                break;
            }
        }
        *retries += 1;
        now.checked_add(delay.max(server)).map_or(failed, wait)
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    fn policy() -> RetryPolicy {
        RetryPolicy {
            max_retries: 3,
            initial_delay: Duration::from_secs(1),
            max_delay: Duration::from_secs(3),
            attempt_timeout: Duration::from_secs(30),
        }
    }

    #[test]
    fn maximum_retry_counter_saturates_without_rolling_over_to_a_new_budget() {
        let p = RetryPolicy {
            max_retries: u8::MAX,
            ..policy()
        };
        let mut retries = u8::MAX - 1;
        let now = Instant::now();
        let reason = HttpError::RetryAfter {
            status: 503,
            delay: p.max_delay,
        };
        assert_eq!(
            p.after(reason, &mut retries, now),
            HttpState::Waiting {
                until: now + p.max_delay,
                reason
            }
        );
        assert_eq!(retries, u8::MAX);
        assert_eq!(
            p.after(reason, &mut retries, now),
            HttpState::Failed(reason)
        );
        assert_eq!(retries, u8::MAX);
    }

    #[test]
    fn revoked_or_locally_blocked_requests_do_not_spend_the_last_retry() {
        let p = policy();
        let mut retries = p.max_retries - 1;
        let now = Instant::now();
        for e in [
            HttpError::Cancelled,
            HttpError::Kernel(Error::Paused),
            HttpError::Network(NetworkError::Control(Error::Deleting)),
        ] {
            assert_eq!(p.after(e, &mut retries, now), HttpState::Queued);
        }
        for reason in [
            HttpError::Kernel(Error::Blocked),
            HttpError::Kernel(Error::Draining),
            HttpError::Io(ErrorKind::WouldBlock),
        ] {
            assert_eq!(
                p.after(reason, &mut retries, now),
                HttpState::Waiting {
                    until: now + p.initial_delay,
                    reason
                }
            );
        }
        assert_eq!(retries, p.max_retries - 1);
        assert!(matches!(
            p.after(HttpError::Timeout, &mut retries, now),
            HttpState::Waiting { .. }
        ));
        assert_eq!(retries, p.max_retries);
    }

    #[test]
    fn transport_backoff_is_bounded_and_admission_does_not_spend_retries() {
        let policy = policy();
        let now = Instant::now();
        let mut count = 0;
        for (error, seconds) in [
            (HttpError::Network(NetworkError::Capacity), 1),
            (
                HttpError::Network(NetworkError::RetryAt(now + Duration::from_secs(6))),
                6,
            ),
            (HttpError::Timeout, 1),
            (HttpError::Status(503), 2),
            (
                HttpError::RetryAfter {
                    status: 429,
                    delay: Duration::ZERO,
                },
                3,
            ),
        ] {
            assert_eq!(
                policy.after(error, &mut count, now),
                HttpState::Waiting {
                    reason: error,
                    until: now + Duration::from_secs(seconds),
                }
            );
        }
        assert_eq!(count, 3);
        assert_eq!(
            policy.after(HttpError::Timeout, &mut count, now),
            HttpState::Failed(HttpError::Timeout)
        );
    }

    #[test]
    fn policy_identity_and_storage_failures_never_fall_back_to_another_request() {
        let now = Instant::now();
        let mut count = 0;
        for error in [
            HttpError::Policy,
            HttpError::Status(401),
            HttpError::Status(404),
            HttpError::Range,
            HttpError::Header,
            HttpError::Encoding,
            HttpError::Kernel(Error::Storage),
            HttpError::Kernel(Error::FileChanged),
            HttpError::Network(NetworkError::Failed(Failure::Credentials)),
            HttpError::RetryAfter {
                status: 503,
                delay: Duration::MAX,
            },
        ] {
            assert_eq!(
                policy().after(error, &mut count, now),
                HttpState::Failed(error)
            );
        }
        assert_eq!(count, 0);
        let no_retry = RetryPolicy {
            max_retries: 0,
            ..policy()
        };
        assert_eq!(
            no_retry.after(HttpError::Incomplete, &mut count, now),
            HttpState::Failed(HttpError::Incomplete)
        );
    }
}
