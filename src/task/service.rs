//! 仅累计可服务区间，重启后用持久化时长重新开始单调计时。
use super::*;
use std::time::Duration;
use tokio::time::Instant;

impl Progress {
    pub(super) fn elapsed(&self) -> Duration {
        let elapsed = self
            .served
            .saturating_add(self.since.map_or(Duration::ZERO, |start| start.elapsed()));
        if let SharePolicy::Seconds(seconds) = self.policy {
            // 定时器晚调度不能额外计入超出目标的时长，也不能减去此前积累的时间。
            return elapsed.min(self.served.max(Duration::from_secs(seconds.get())));
        }
        elapsed
    }

    pub(super) fn service(&mut self, enabled: bool) -> Option<Instant> {
        let running = enabled && self.completed_size.is_some() && !self.reached();
        if !running && self.since.is_some() {
            self.served = self.elapsed();
            self.since = None;
            self.upload_dirty = true;
        }
        if !running {
            return None;
        }
        let start = *self.since.get_or_insert_with(Instant::now);
        if let SharePolicy::Seconds(seconds) = self.policy {
            return start
                .checked_add(Duration::from_secs(seconds.get()).saturating_sub(self.served));
        }
        None
    }
}

impl Task {
    pub(super) fn update_service(&self, enabled: bool) -> Option<Instant> {
        if self.key.protocol == Protocol::Http {
            return None;
        }
        let allowed = enabled
            && !self.offline
            && !self.needs_prepare
            && !self.deleting
            && !self.paused
            && !self.finalizing
            && !self.sharing_stopped()
            && self.authorized.bytes > 0
            && !self.managed.as_ref().is_some_and(|disk| disk.revoked());
        let (deadline, reached) = {
            let mut p = self.progress.lock().unwrap();
            let next = p.service(allowed && !self.clock_blocked);
            (next, p.reached())
        };
        if !allowed || reached {
            self.up.stop();
        }
        deadline
    }
}

impl Engine {
    pub(crate) fn service_deadline(
        &mut self,
        online: bool,
        uploads_enabled: bool,
        blocked: impl Fn(Protocol) -> bool,
    ) -> Option<Instant> {
        self.tasks
            .iter_mut()
            .filter_map(|(&id, task)| {
                task.offline = !online;
                // 普通限速、单个 Peer 受限、暂时排队仍算可服务。名额降至零时允许已有上传收尾。
                task.clock_blocked = task.key.protocol != Protocol::Http
                    && ((!uploads_enabled && !task.up.busy())
                        || self.bandwidth.blocked(
                            crate::bandwidth::Flow(id, task.key.protocol, Direction::Upload),
                            None,
                        ));
                task.update_service(!blocked(task.key.protocol))
            })
            .min()
    }
}
