//! P2P 业务重试按连续失败次数线性增长。计数归各自的 Peer、站点或查找会话所有。
use std::time::Duration;

pub(crate) const BT_TRANSPORT: Linear = Linear::seconds(10, 1800);
pub(crate) const BT_VALIDATION: Linear = Linear::seconds(60, 7200);
pub(crate) const TRACKER: Linear = Linear::seconds(30, 1800);
pub(crate) const DHT_LOOKUP: Linear = Linear::seconds(15, 300);
pub(crate) const ED2K_SERVER: Linear = Linear::seconds(15, 300);

#[derive(Clone, Copy)]
pub(crate) struct Linear {
    pub(crate) step: Duration,
    limit: Duration,
}

impl Linear {
    const fn seconds(step: u64, limit: u64) -> Self {
        Self {
            step: Duration::from_secs(step),
            limit: Duration::from_secs(limit),
        }
    }

    /// 已有记录只读取延迟，恢复任务时不能把上次的失败再计一次。
    pub(crate) fn delay(self, failures: u8) -> Duration {
        (self.step * u32::from(failures)).min(self.limit)
    }

    pub(crate) fn failed(self, failures: &mut u8) -> Duration {
        *failures = failures.saturating_add(1);
        self.delay(*failures)
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn failure_delays_grow_linearly_and_stay_capped_after_counter_saturation() {
        for (policy, step, limit) in [
            (BT_TRANSPORT, 10, 1800),
            (BT_VALIDATION, 60, 7200),
            (TRACKER, 30, 1800),
            (DHT_LOOKUP, 15, 300),
            (ED2K_SERVER, 15, 300),
        ] {
            let mut failures = 0;
            assert_eq!(policy.delay(failures), Duration::ZERO);
            for count in 1..=300 {
                let delay = policy.failed(&mut failures);
                assert_eq!(delay, Duration::from_secs((step * count).min(limit)));
                assert_eq!(policy.delay(failures), delay);
            }
            assert_eq!(failures, u8::MAX);
        }
    }
}
