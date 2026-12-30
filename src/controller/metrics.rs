//! 跨会话统计与正文恢复分开。统计可以晚一个采样周期，不能据此决定跳过哪些片。
use crate::{Direction, Download, Engine, Error, Scope, Share, TaskId};
use serde::{Deserialize, Serialize};
use std::{
    collections::{HashMap, HashSet, VecDeque},
    time::Duration,
};
use tokio::time::Instant;

#[derive(Clone, Copy, Default, Serialize, Deserialize)]
pub struct SpeedSample {
    pub at_ms: u64,    // 采样结束的 Unix 毫秒
    pub download: u64, // 平滑下载速度，字节/秒
}

/// 可选的展示历史，不参与恢复和进度计算。
#[derive(Clone, Default, Serialize, Deserialize)]
pub struct TaskMetrics {
    #[serde(default)]
    pub speed_history: Vec<SpeedSample>,
}

impl TaskMetrics {
    fn push(&mut self, sample: SpeedSample) -> bool {
        if self
            .speed_history
            .last()
            .is_some_and(|s| s.download == sample.download)
        {
            return false;
        }
        // 保持最近 50 个变化点。历史区满后合并时间最接近的相邻样本。
        if self.speed_history.len() >= 100 {
            let index = self.speed_history[..50]
                .windows(2)
                .enumerate()
                .min_by_key(|(_, pair)| pair[1].at_ms.saturating_sub(pair[0].at_ms))
                .map(|(i, _)| i)
                .unwrap();
            let older = self.speed_history.remove(index);
            let next = &mut self.speed_history[index];
            next.download = older.download.midpoint(next.download);
        }
        self.speed_history.push(sample);
        true
    }
}

const INTERVAL: Duration = Duration::from_millis(500);
const WINDOW: usize = 4;

/// 仅本次运行的实时速率。
#[derive(Clone, Copy, Debug, Default, PartialEq, Eq, Serialize)]
pub struct TaskRates {
    pub download_rate: u64,
    pub upload_rate: u64,
}

/// 两个方向各有自己的时间基线。下载结束时不能清空仍在分享的上传窗口。
#[derive(Default)]
struct RateWindow {
    since: Option<Instant>,
    bytes: u128, // 上次结算的累计计数
    intervals: VecDeque<(Duration, u128)>,
    rate: u64,
}

impl RateWindow {
    /// 只在首个传输许可到来时开始计时。后续分片和 Peer 共享同一份采样。
    fn begin(&mut self, now: Instant) {
        self.since.get_or_insert(now);
    }

    // 多个任务共用计时器。错峰启动时不能把第一个极短区间换算成永久峰值。
    fn due(&self, now: Instant) -> bool {
        self.since
            .is_some_and(|since| now.duration_since(since) >= INTERVAL)
    }

    /// 汇总最近四个区间的字节数和实际用时，避免调度延迟改变速率。
    fn measure(&mut self, now: Instant, total: u128, running: bool) {
        let Some(since) = self.since else {
            return;
        };
        let elapsed = now.duration_since(since);
        let delta = total.saturating_sub(self.bytes);
        self.bytes = total;
        self.since = Some(now);
        // 刚采样就暂停或完成时，没有新数据的尾段不应挤掉一个完整区间。
        if delta == 0 && elapsed < INTERVAL {
            return;
        }
        if self.intervals.len() == WINDOW {
            self.intervals.pop_front();
        }
        self.intervals.push_back((elapsed, delta));
        let bytes = self.intervals.iter().map(|s| s.1).sum::<u128>();
        let duration = self.intervals.iter().map(|s| s.0).sum::<Duration>();
        // 极短的本地传输也会在结束时结算一次，计时精度最低按 1ms 处理。
        let nanos = duration.as_nanos().max(1_000_000);
        let rate = bytes.saturating_mul(1_000_000_000) / nanos;
        self.rate = rate.min(u128::from(u64::MAX)) as u64;
        if !running && bytes == 0 {
            self.stop();
        }
    }

    fn stop(&mut self) {
        self.since = None;
        self.intervals.clear();
        self.rate = 0;
    }
}

/// 只有 data 需要写入 task_resume.metrics。时间基线和窗口每次启动重新建立。
#[derive(Default)]
struct TaskSampler {
    data: TaskMetrics,
    down: RateWindow,
    up: RateWindow,
}

impl TaskSampler {
    fn rates(&self) -> TaskRates {
        TaskRates {
            download_rate: self.down.rate,
            upload_rate: self.up.rate,
        }
    }

    fn active(&self) -> bool {
        self.down.since.is_some() || self.up.since.is_some()
    }

    fn record(&mut self, at_ms: u64) -> bool {
        let download = self.down.rate;
        (download != 0 || !self.data.speed_history.is_empty())
            && self.data.push(SpeedSample { at_ms, download })
    }
}

#[derive(Default)]
pub(crate) struct Samples {
    tasks: HashMap<TaskId, TaskSampler>,
    active: HashSet<TaskId>, // 正在传输或仍有窗口等待归零
    dirty: HashSet<TaskId>,  // 尚未保存的统计
    next_tick: Option<Instant>,
}

fn transferred(engine: &Engine, id: TaskId) -> u128 {
    engine
        .bandwidth()
        .usage(Scope::Task(id, Direction::Download))
        .transferred
}

impl Samples {
    pub(super) fn restore(
        &mut self,
        id: TaskId,
        mut data: TaskMetrics,
        uploaded: u128,
        downloaded: u128,
    ) {
        if data.speed_history.len() > 100 {
            data.speed_history.drain(..data.speed_history.len() - 100);
        }
        let mut sampler = TaskSampler {
            data,
            ..Default::default()
        };
        // 同一会话从已完成索引重新开始调度时，累计下载量也已有基线。
        sampler.down.bytes = downloaded;
        sampler.up.bytes = uploaded;
        self.tasks.insert(id, sampler);
    }

    pub(super) fn rates(&self, id: TaskId) -> TaskRates {
        self.tasks
            .get(&id)
            .map(TaskSampler::rates)
            .unwrap_or_default()
    }

    pub(super) fn view(&self, engine: &Engine, id: TaskId) -> Result<TaskMetrics, Error> {
        engine.snapshot(id)?;
        Ok(self
            .tasks
            .get(&id)
            .map(|s| s.data.clone())
            .unwrap_or_default())
    }

    pub(super) fn begin(&mut self, id: TaskId, direction: Direction) {
        let now = Instant::now();
        let sampler = self.tasks.entry(id).or_default();
        match direction {
            Direction::Download => sampler.down.begin(now),
            Direction::Upload => sampler.up.begin(now),
        }
        self.active.insert(id);
        self.next_tick.get_or_insert(now + INTERVAL);
    }

    pub(super) fn deadline(&self) -> Option<Instant> {
        self.next_tick
    }

    /// 没有监听器时也要采样。不能从宿主消费的 IO 变化集合取任务。
    pub(super) fn tick(&mut self, engine: &Engine) -> Result<(), Error> {
        self.update_active(engine, super::Target::All, Reason::Tick)?;
        self.next_tick = (!self.active.is_empty()).then(|| Instant::now() + INTERVAL);
        Ok(())
    }

    /// 只在状态转换涉及停止时结算末段，改优先级等操作不会切断测速窗口。
    pub(super) fn refresh(&mut self, engine: &Engine, id: TaskId) -> Result<(), Error> {
        self.update(engine, id, Reason::State)
    }

    pub(super) fn stop(&mut self, engine: &Engine, target: super::Target) -> Result<(), Error> {
        self.update_active(engine, target, Reason::Stop)
    }

    pub(super) fn refresh_active(&mut self, engine: &Engine) -> Result<(), Error> {
        self.update_active(engine, super::Target::All, Reason::State)
    }

    fn update_active(
        &mut self,
        engine: &Engine,
        target: super::Target,
        reason: Reason,
    ) -> Result<(), Error> {
        for id in self.active.iter().copied().collect::<Vec<_>>() {
            if matches!(target, super::Target::All)
                || target.matches(id, engine.snapshot(id)?.protocol)
            {
                self.update(engine, id, reason)?;
            }
        }
        Ok(())
    }

    fn update(&mut self, engine: &Engine, id: TaskId, reason: Reason) -> Result<(), Error> {
        let s = engine.snapshot(id)?;
        if s.deleting || engine.recovery_blocked(id)? {
            if let Some(entry) = self.tasks.get_mut(&id) {
                entry.down.stop();
                entry.up.stop();
            }
            self.active.remove(&id);
            return Ok(());
        }
        let now = Instant::now();
        let at_ms = crate::task::now_ms();
        let entry = self.tasks.entry(id).or_default();
        let old = entry.rates();
        let complete = s.download == Download::Completed;
        // 暂停命令会等待在途读写退出，收到 Stop 时再结算，避免遗漏尾部流量。
        let stopping = matches!(reason, Reason::Stop);
        let stop_down = stopping || complete;
        let stop_up = stopping
            || matches!(
                s.share,
                Share::Stopped | Share::TargetReached | Share::Paused
            );
        let tick = matches!(reason, Reason::Tick);
        let active = s.download == Download::Active;
        let mut measured = false;
        if entry.down.since.is_some() && (stop_down || tick && entry.down.due(now)) {
            entry.down.measure(
                now,
                if s.protocol == crate::Protocol::Bt
                    && let Some(disk) = engine.current_disk(id)
                {
                    entry.down.bytes + u128::from(disk.take_bt_received())
                } else {
                    transferred(engine, id)
                },
                active || s.download == Download::Stopping,
            );
            measured = true;
        }
        if entry.up.since.is_some() && (stop_up || tick && entry.up.due(now)) {
            entry.up.measure(
                now,
                s.uploaded,
                matches!(s.share, Share::Serving | Share::Stopping),
            );
            measured = true;
        }
        // 短于一个采样周期的小文件也保留末段速率。当前值单独清零。
        if measured && entry.record(at_ms) {
            self.dirty.insert(id);
        }
        if stop_down {
            entry.down.stop();
        }
        if stop_up {
            entry.up.stop();
        }
        if !entry.active() {
            self.active.remove(&id);
            if self.active.is_empty() {
                self.next_tick = None;
            }
        }
        if old != entry.rates() || measured && !tick {
            // 断流归零时可能已无网络或写盘事件，按 ID 主动通知详情变化。
            engine.bandwidth().activity.task(id);
        }
        Ok(())
    }

    /// 单写者在事务提交前只处理查询。写成功后才清除本批标记。
    pub(super) fn changes(&self) -> Vec<(TaskId, TaskMetrics)> {
        self.dirty
            .iter()
            .map(|&id| (id, self.tasks[&id].data.clone()))
            .collect()
    }

    pub(super) fn saved(&mut self) {
        self.dirty.clear();
    }

    pub(super) fn remove(&mut self, id: TaskId) {
        self.tasks.remove(&id);
        self.dirty.remove(&id);
        self.active.remove(&id);
        if self.active.is_empty() {
            self.next_tick = None;
        }
    }
}

#[derive(Clone, Copy)]
enum Reason {
    Tick,
    State,
    Stop,
}

#[cfg(test)]
#[test]
fn restored_upload_bytes_are_not_counted_again_as_new_traffic() {
    let id = TaskId(1, 1);
    let mut samples = Samples::default();
    let saved = TaskMetrics::default();
    samples.restore(id, saved, 2000, 0);
    assert_eq!(samples.rates(id).upload_rate, 0);
    let up = &mut samples.tasks.get_mut(&id).unwrap().up;
    let start = Instant::now();
    up.begin(start);
    up.measure(start + INTERVAL, 2050, true);
    assert_eq!(up.rate, 100);
}

#[cfg(test)]
#[test]
fn rate_weights_delayed_ticks_by_elapsed_time_and_ignores_empty_tail() {
    let start = Instant::now();
    let mut window = RateWindow::default();
    window.begin(start);
    window.measure(start + INTERVAL, 500, true);
    window.measure(start + INTERVAL * 3, 3000, true);
    assert_eq!(window.rate, 2000);
    window.measure(start + INTERVAL * 4, 4000, true);
    window.measure(start + INTERVAL * 5, 5000, true);
    window.measure(start + INTERVAL * 5 + Duration::from_millis(1), 5000, false);
    assert_eq!(window.rate, 2000);
}

#[cfg(test)]
#[test]
fn history_keeps_recent_changes_and_merges_older_samples() {
    let mut metrics = TaskMetrics::default();
    for i in 1..=201 {
        let sample = SpeedSample {
            at_ms: i,
            download: i,
        };
        metrics.push(sample);
        metrics.push(sample);
    }
    assert_eq!(metrics.speed_history.len(), 100);
    assert_eq!(metrics.speed_history[50].download, 152);
    assert_eq!(metrics.speed_history[99].download, 201);
}
