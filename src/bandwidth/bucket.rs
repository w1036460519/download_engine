//! 所有桶共享同一套定点补充、预扣和退款规则。
use super::{Limit, Usage};
use std::time::Duration;
use tokio::time::Instant;

// 余额单位为十亿分之一字节，低于 1 字节/毫秒的速率也不会丢失小数。
const UNIT: u128 = 1_000_000_000;

#[derive(Default)]
pub(super) struct Bucket {
    pub(super) limit: Limit,
    last: Option<Instant>,
    credit: u128,
    pub(super) usage: Usage,
}

impl Bucket {
    pub(super) fn update(&mut self, limit: Limit, now: Instant) {
        self.refill(now);
        self.limit = limit;
        self.clamp();
    }

    fn clamp(&mut self) {
        let ceiling = match self.limit {
            Limit::Rate { burst, .. } => {
                u128::from(burst.get()).saturating_sub(self.usage.held) * UNIT
            }
            _ => 0,
        };
        self.credit = self.credit.min(ceiling);
    }

    pub(super) fn refill(&mut self, now: Instant) {
        if let Some(previous) = self.last.replace(now)
            && let Limit::Rate {
                bytes_per_second, ..
            } = self.limit
        {
            let earned = (now - previous)
                .as_nanos()
                .saturating_mul(bytes_per_second.get().into());
            self.credit = self.credit.saturating_add(earned);
            self.clamp();
        }
    }

    // None 表示只需等待配置变更或在途许可归还。
    pub(super) fn wait(&self, minimum: usize) -> Option<Duration> {
        match self.limit {
            Limit::Unlimited => Some(Duration::ZERO),
            Limit::Blocked => None,
            Limit::Rate {
                bytes_per_second,
                burst,
            } => {
                if self.usage.held + minimum as u128 > u128::from(burst.get()) {
                    return None;
                }
                let missing = (UNIT * minimum as u128).saturating_sub(self.credit);
                Some(Duration::from_nanos(
                    u64::try_from(missing.div_ceil(bytes_per_second.get().into()))
                        .unwrap_or(u64::MAX),
                ))
            }
        }
    }

    pub(super) fn available(&self) -> usize {
        match self.limit {
            Limit::Unlimited => usize::MAX,
            Limit::Blocked => 0,
            Limit::Rate { .. } => usize::try_from(self.credit / UNIT).unwrap_or(usize::MAX),
        }
    }

    pub(super) fn reserve(&mut self, n: usize) {
        if matches!(self.limit, Limit::Rate { .. }) {
            self.credit -= n as u128 * UNIT;
        }
        self.usage.held += n as u128;
    }

    pub(super) fn settle(&mut self, grant: usize, used: usize) {
        self.usage.held -= grant as u128;
        self.usage.transferred += used as u128;
        let refund = (grant - used) as u128;
        self.usage.refunded += refund;
        self.credit += refund * UNIT;
        self.clamp();
    }
}
