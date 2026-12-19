//! 独立于用户令牌的时延窗口和重传计时。两端时钟无需同步，比较的是单向样本相对基线的变化。
use super::wire::MSS;
use std::{collections::VecDeque, time::Duration};
use tokio::time::Instant;

pub(super) struct Control {
    pub limit: usize,               // 最大在途字节
    pub rto: Duration,              // 当前重传期限
    rtt: Option<f64>,               // 仅统计未重传的往返，单位秒
    variance: f64,                  // 绝对偏差的滑动估计
    base: VecDeque<(Instant, u32)>, // 最近两分钟的分段最小值
    recent: VecDeque<u32>,          // 平滑短暂排队的最近样本
    last_loss: Option<Instant>,     // 同轮丢包只退让一次
}
impl Default for Control {
    fn default() -> Self {
        Self {
            limit: 2 * MSS,
            rto: Duration::from_secs(1),
            rtt: None,
            variance: 0.,
            base: VecDeque::new(),
            recent: VecDeque::new(),
            last_loss: None,
        }
    }
}
fn delta(a: u32, b: u32) -> i32 {
    a.wrapping_sub(b) as i32
}
impl Control {
    pub fn sample(&mut self, elapsed: Duration) {
        let seconds = elapsed.as_secs_f64();
        if let Some(rtt) = self.rtt {
            self.variance += ((seconds - rtt).abs() - self.variance) / 4.;
            self.rtt = Some(rtt + (seconds - rtt) / 8.);
        } else {
            self.rtt = Some(seconds);
            self.variance = seconds / 2.;
        }
        self.rto =
            Duration::from_secs_f64((self.rtt.unwrap() + 4. * self.variance).clamp(0.5, 60.));
    }

    pub fn acknowledged(&mut self, delay: u32, bytes: usize, full: bool) {
        if bytes == 0 || delay == 0 {
            return;
        }
        let now = Instant::now();
        while self
            .base
            .front()
            .is_some_and(|(at, _)| now - *at >= Duration::from_secs(120))
        {
            self.base.pop_front();
        }
        if let Some((at, value)) = self.base.back_mut()
            && now - *at < Duration::from_secs(10)
        {
            if delta(delay, *value) < 0 {
                *value = delay;
            }
        } else {
            self.base.push_back((now, delay));
        }
        let base = self
            .base
            .iter()
            .map(|&(_, d)| d)
            .reduce(|a, b| if delta(a, b) < 0 { a } else { b })
            .unwrap_or(delay);
        self.recent.push_back(delay);
        if self.recent.len() > 3 {
            self.recent.pop_front();
        }
        let queued = self
            .recent
            .iter()
            .map(|&d| delta(d, base).max(0))
            .min()
            .unwrap_or(0);
        let gain = (1. - f64::from(queued) / 100_000.).clamp(-1., 1.);
        if gain > 0. && !full {
            return;
        }
        let change = gain * MSS as f64 * (bytes as f64 / self.limit as f64).min(1.);
        self.limit = (self.limit as f64 + change).clamp(150., (64 * MSS) as f64) as usize;
    }
    pub fn loss(&mut self, timeout: bool) {
        let now = Instant::now();
        if timeout {
            self.limit = 150;
            self.rto = (self.rto * 2).min(Duration::from_secs(60));
        } else if self
            .last_loss
            .is_none_or(|t| now - t >= Duration::from_secs_f64(self.rtt.unwrap_or(0.5).max(0.001)))
        {
            self.limit = (self.limit / 2).max(150);
        } else {
            return;
        }
        self.last_loss = Some(now);
    }
}
