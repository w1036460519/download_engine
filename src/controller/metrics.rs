//! 跨会话统计与正文恢复分开。统计可以晚一个采样周期，不能据此决定跳过哪些片。
use crate::{Direction, Download, Engine, Error, Scope, Snapshot, TaskId};
use serde::{Deserialize, Serialize};
use std::{
    collections::HashMap,
    time::{SystemTime, UNIX_EPOCH},
};
use tokio::time::Instant;

#[derive(Clone, Copy, Default, Serialize, Deserialize)]
pub struct SpeedSample {
    pub at_ms: u64,    // 采样结束的 Unix 毫秒
    pub download: u64, // 本段平均下载速度，字节/秒
    pub upload: u64,   // 本段平均上传速度，字节/秒
}

/// 应用详情页和恢复库共用，区分重复传输产生的流量和真正完成的字节。
#[derive(Clone, Default, Serialize, Deserialize)]
pub struct TaskMetrics {
    pub total_size: Option<u64>,    // 真实文件总大小，不含协议填充
    pub selected_size: Option<u64>, // 参与下载进度计算的文件大小
    pub total_done: u64,            // 仅计算选中的、已经提交的内容
    pub total_download: u128,       // 包含重试及未选跨文件字节
    pub total_upload: u128,
    pub max_download_rate: u64,
    pub max_upload_rate: u64,
    pub download_duration_ms: u64,
    pub share_duration_ms: u64,
    pub started_at_ms: Option<u64>,
    pub completed_at_ms: Option<u64>,
    pub updated_at_ms: u64,
    pub speed_history: Vec<SpeedSample>,
}

impl TaskMetrics {
    fn progress(&mut self, engine: &Engine, id: TaskId, s: Snapshot) {
        // BT 逻辑长度包含对齐空隙。文件清单绑定后，改选只影响 selected_size。
        if s.protocol == crate::Protocol::Bt && s.selected_size.is_some() {
            self.total_size.get_or_insert_with(|| {
                engine.current_disk(id).map_or(s.size, |disk| {
                    disk.manifest
                        .parts
                        .iter()
                        .filter(|p| p.selected || p.skipped)
                        .map(|p| p.span.end - p.span.start)
                        .sum()
                })
            });
        } else {
            self.total_size = s.selected_size.map(|_| s.size);
        }
        self.selected_size = s.selected_size;
        self.total_done = s.recoverable;
        self.total_upload = s.uploaded;
        self.share_duration_ms = s.served.as_millis() as u64;
        if s.download != Download::Completed {
            self.completed_at_ms = None;
        }
    }

    fn push(&mut self, sample: SpeedSample) {
        if self
            .speed_history
            .last()
            .is_some_and(|s| (s.download, s.upload) == (sample.download, sample.upload))
        {
            return;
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
            next.upload = older.upload.midpoint(next.upload);
        }
        self.speed_history.push(sample);
    }
}

struct Sample {
    data: TaskMetrics,
    previous: Instant, // 单调时钟只在本次会话内有效
    downloaded: u128,  // 本次运行的累计流量
    active: bool,
    dirty: bool,
}

#[derive(Default)]
pub(crate) struct Samples(HashMap<TaskId, Sample>);

fn now_ms() -> u64 {
    SystemTime::now()
        .duration_since(UNIX_EPOCH)
        .unwrap_or_default()
        .as_millis() as u64
}

fn transferred(engine: &Engine, id: TaskId) -> u128 {
    engine
        .bandwidth()
        .usage(Scope::Task(id, Direction::Download))
        .transferred
}

impl Samples {
    pub(crate) fn restore(&mut self, id: TaskId, mut data: TaskMetrics) {
        if data.speed_history.len() > 100 {
            data.speed_history.drain(..data.speed_history.len() - 100);
        }
        self.0.insert(
            id,
            Sample {
                data,
                previous: Instant::now(),
                downloaded: 0,
                active: false,
                dirty: false,
            },
        );
    }

    pub(super) fn view(&self, engine: &Engine, id: TaskId) -> Result<TaskMetrics, Error> {
        let snapshot = engine.snapshot(id)?;
        let mut data = self.0.get(&id).map(|s| s.data.clone()).unwrap_or_default();
        let previous = self.0.get(&id).map_or(0, |s| s.downloaded);
        data.total_download += transferred(engine, id).saturating_sub(previous);
        data.progress(engine, id, snapshot);
        Ok(data)
    }

    pub(super) fn sample(&mut self, engine: &Engine, id: TaskId) -> Result<(), Error> {
        let s = engine.snapshot(id)?;
        if s.deleting || engine.recovery_blocked(id)? {
            return Ok(());
        }
        let now = Instant::now();
        let at_ms = now_ms();
        let entry = self.0.entry(id).or_insert_with(|| Sample {
            data: TaskMetrics {
                total_upload: s.uploaded,
                ..Default::default()
            },
            previous: now,
            downloaded: 0,
            active: false,
            dirty: false,
        });
        let data = &mut entry.data;
        let elapsed = now.duration_since(entry.previous).as_millis() as u64;
        let total = transferred(engine, id);
        let down = total.saturating_sub(entry.downloaded);
        let up = s.uploaded.saturating_sub(data.total_upload);
        let active = s.download == Download::Active;
        let complete = s.download == Download::Completed;
        let changed = entry.active
            || active
            || down != 0
            || up != 0
            || data.updated_at_ms == 0
            || data.completed_at_ms.is_some() != complete
            || data.selected_size != s.selected_size
            || data.total_done != s.recoverable
            || data.share_duration_ms != s.served.as_millis() as u64
            || data
                .speed_history
                .last()
                .is_some_and(|v| v.download != 0 || v.upload != 0);
        entry.previous = now;
        if !changed {
            return Ok(());
        }
        if entry.active || down != 0 {
            data.download_duration_ms = data.download_duration_ms.saturating_add(elapsed);
        }
        entry.active = active;
        entry.downloaded = total;
        data.total_download += down;
        data.progress(engine, id, s);
        data.updated_at_ms = at_ms;
        if active || down != 0 || complete {
            data.started_at_ms
                .get_or_insert(at_ms.saturating_sub(elapsed));
        }
        if complete {
            data.completed_at_ms.get_or_insert(at_ms);
        }
        if elapsed > 0 && (down != 0 || up != 0 || !data.speed_history.is_empty()) {
            let rate = |bytes: u128| {
                (bytes.saturating_mul(1000) / u128::from(elapsed)).min(u128::from(u64::MAX)) as u64
            };
            let sample = SpeedSample {
                at_ms,
                download: rate(down),
                upload: rate(up),
            };
            data.max_download_rate = data.max_download_rate.max(sample.download);
            data.max_upload_rate = data.max_upload_rate.max(sample.upload);
            data.push(sample);
        }
        entry.dirty = true;
        Ok(())
    }

    pub(super) fn take_changes(&mut self) -> Vec<(TaskId, TaskMetrics)> {
        self.0
            .iter_mut()
            .filter_map(|(&id, s)| std::mem::take(&mut s.dirty).then(|| (id, s.data.clone())))
            .collect()
    }

    pub(super) fn remove(&mut self, id: TaskId) {
        self.0.remove(&id);
    }
}

#[cfg(test)]
#[test]
fn history_keeps_recent_changes_and_merges_older_samples() {
    let mut metrics = TaskMetrics::default();
    for i in 1..=201 {
        let sample = SpeedSample {
            at_ms: i,
            download: i,
            upload: 0,
        };
        metrics.push(sample);
        metrics.push(sample);
    }
    assert_eq!(metrics.speed_history.len(), 100);
    assert_eq!(metrics.speed_history[50].download, 152);
    assert_eq!(metrics.speed_history[99].download, 201);
}
