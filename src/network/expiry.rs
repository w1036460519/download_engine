//! 有界来源表的惰性过期。单独保存下次清理的最早时刻，不为每条来源创建计时器。
use tokio::time::Instant;

#[derive(Default)]
pub(crate) struct Expiry(Option<Instant>);

impl Expiry {
    /// 新增记录时登记。删除或续期无需反查，最多触发一次提前扫描。
    pub(crate) fn note(&mut self, deadline: Instant) {
        self.0 = Some(self.0.map_or(deadline, |t| t.min(deadline)));
    }

    /// 到期后取走旧时刻。调用方在同一次遍历中用 note 登记仍有效的记录。
    pub(crate) fn begin_sweep(&mut self, now: Instant) -> bool {
        self.0.take_if(|at| *at <= now).is_some()
    }

    pub(crate) fn retain(&mut self, deadline: Instant, now: Instant) -> bool {
        if deadline <= now {
            return false;
        }
        self.note(deadline);
        true
    }
}
