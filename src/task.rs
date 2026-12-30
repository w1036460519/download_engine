//! 单写者任务控制器。运行句柄代表工作仍未退出，取消后须释放所有副本。
pub(crate) mod registry;
mod run;
use crate::{
    Bandwidth, Direction, Protocol,
    model::{Download, Error, Share, SharePolicy, Snapshot, TaskId, TaskKey},
};
pub use run::Run;
use std::{
    collections::{BTreeMap, HashMap},
    ops::Range,
    sync::{
        Arc, Mutex,
        atomic::{AtomicI64, Ordering},
    },
};
use tokio::sync::watch;
use tokio_util::sync::CancellationToken;

/// 仅供宿主订阅任务变化，不接入下载调度。慢订阅者自动合并通知，不为每个块排队。
#[derive(Clone)]
pub(crate) struct TaskEvents(watch::Sender<()>);

impl Default for TaskEvents {
    fn default() -> Self {
        Self(watch::channel(()).0)
    }
}

impl TaskEvents {
    pub(crate) fn subscribe(&self) -> watch::Receiver<()> {
        self.0.subscribe()
    }

    pub(crate) fn publish(&self) {
        let _ = self.0.send(());
    }
}

#[derive(Default)]
struct Progress {
    policy: SharePolicy,
    uploaded: u128,
    upload_dirty: bool,
    reserved: u128,
    completed_size: Option<u64>,
    completed_at_ms: Option<u64>,
    served: std::time::Duration,
    since: Option<tokio::time::Instant>,
}

impl Progress {
    fn remaining(&self) -> Option<u128> {
        let size = self.completed_size?;
        match self.policy {
            SharePolicy::Seconds(seconds) => {
                (self.elapsed() >= std::time::Duration::from_secs(seconds.get())).then_some(0)
            }
            SharePolicy::Unlimited => None,
            SharePolicy::StopOnCompletion => Some(0),
            SharePolicy::Ratio(ratio) if size != 0 => {
                Some((u128::from(size) * u128::from(ratio.get())).saturating_sub(self.uploaded))
            }
            SharePolicy::Ratio(_) => None,
        }
    }

    fn reached(&self) -> bool {
        self.remaining() == Some(0)
    }
}

#[derive(Default)]
pub(crate) struct Ranges {
    // 仅记录存储层确认的可分享完整单元。相邻和重复回执合并。
    spans: BTreeMap<u64, u64>,
    pub(crate) bytes: u64,
}

impl Ranges {
    pub(crate) fn available_from(&self, start: u64) -> u64 {
        self.spans
            .range(..=start)
            .next_back()
            .map_or(0, |(_, end)| end.saturating_sub(start))
    }
    pub(crate) fn contains(&self, range: &Range<u64>) -> bool {
        self.spans
            .range(..=range.start)
            .next_back()
            .is_some_and(|(_, &end)| range.end <= end)
    }

    // 移除失败片，保留左右相邻片（即使此前已合并成一个区间）。
    pub(crate) fn remove(&mut self, range: Range<u64>) {
        while let Some((&start, &end)) = self.spans.range(..range.end).next_back() {
            if end <= range.start {
                break;
            }
            self.spans.remove(&start);
            self.bytes -= end - start;
            if end > range.end {
                self.insert(range.end..end);
            }
            if start < range.start {
                self.insert(start..range.start);
                break;
            }
        }
    }

    pub(crate) fn insert(&mut self, mut range: Range<u64>) {
        if let Some((&start, &end)) = self.spans.range(..=range.start).next_back()
            && end >= range.start
        {
            range.start = start;
        }
        while let Some((&start, &end)) = self.spans.range(range.start..=range.end).next() {
            self.spans.remove(&start);
            self.bytes -= end - start;
            range.end = range.end.max(end);
        }
        self.bytes += range.end - range.start;
        self.spans.insert(range.start, range.end);
    }
}

#[derive(Default)]
struct Generation(Option<Arc<CancellationToken>>);

impl Generation {
    fn stop(&self) {
        if let Some(token) = &self.0 {
            token.cancel();
        }
    }
    fn busy(&self) -> bool {
        self.0
            .as_ref()
            .is_some_and(|token| Arc::strong_count(token) > 1)
    }
    fn draining(&self) -> bool {
        self.busy() && self.0.as_ref().is_some_and(|token| token.is_cancelled())
    }
    fn open(&mut self) -> Result<Arc<CancellationToken>, Error> {
        if self.draining() {
            return Err(Error::Draining);
        }
        if !self.busy() {
            self.0 = Some(Arc::new(CancellationToken::new()));
        }
        Ok(self.0.as_ref().unwrap().clone())
    }
}

struct Task {
    managed: Option<Arc<crate::storage::Managed>>,
    /// 调度准备因 I/O 中断时保留原完成标记。管理命令仍可保存，传输须等下次复核。
    deferred_completion: Option<(crate::storage::RecoveryBlock, bool)>,
    // 重启和暂停后只标记待准备。直到调度开始前都不探测输出文件。
    needs_prepare: bool,
    stream_end: Option<crate::storage::StreamEnd>,
    http_length: Option<u64>,
    purging: bool,
    key: TaskKey,
    size: u64,
    paused: bool,
    deleting: bool,
    manual_stop: bool,
    // 仅运行期镜像。持久化在会话设置中，不能覆盖用户对单任务的决定。
    global_share_disabled: bool,
    progress: Arc<Mutex<Progress>>,
    verified: Ranges,
    // 首个 BT 单元提交后按清单下标分配。恢复及改选复用同一次断点回放，无需另存计数。
    verified_by_part: Box<[u64]>,
    authorized: Ranges,
    offline: bool,
    clock_blocked: bool, // 禁止上传期间不累计服务时长，不撤销仍有效的在途请求
    durable: Ranges,
    finalizing: bool,
    down: Generation,
    up: Generation,
}

impl Task {
    fn sharing_stopped(&self) -> bool {
        self.manual_stop || self.global_share_disabled
    }

    fn require_recovery(&self) -> Result<(), Error> {
        if self.deferred_completion.is_some() {
            return Err(Error::Storage);
        }
        Ok(())
    }

    fn stop(&self) {
        self.down.stop();
        self.up.stop();
    }

    fn snapshot(&self) -> Snapshot {
        let p = self.progress.lock().unwrap();
        let suspended = self.paused || self.deferred_completion.is_some();
        let download = if p.completed_size.is_some() {
            Download::Completed
        } else if self.down.draining() {
            Download::Stopping
        } else if suspended || self.deleting {
            Download::Paused
        } else if self.down.busy() {
            Download::Active
        } else {
            Download::Queued
        };
        let share = if self.key.protocol == Protocol::Http {
            Share::Unsupported
        } else if self.up.draining() {
            Share::Stopping
        } else if self.deleting || self.sharing_stopped() {
            Share::Stopped
        } else if p.reached() {
            Share::TargetReached
        } else if suspended {
            Share::Paused
        } else if self.authorized.bytes == 0 || self.offline {
            Share::Waiting
        } else if self.up.busy() {
            Share::Serving
        } else {
            Share::Available
        };
        Snapshot {
            protocol: self.key.protocol,
            download,
            completed_at_ms: p.completed_size.and(p.completed_at_ms),
            share,
            policy: p.policy,
            manual_stop: self.manual_stop,
            paused: self.paused,
            deleting: self.deleting,
            size: self
                .stream_end
                .map_or(self.http_length.unwrap_or(self.size), |end| end.length),
            selected_size: self.selected_size(),
            written: self
                .managed
                .as_ref()
                .map_or(self.verified.bytes, |disk| disk.written()),
            verified: self.verified.bytes,
            recoverable: self.durable.bytes,
            uploaded: p.uploaded,
            served: p.elapsed(),
            shareable: self.authorized.bytes,
        }
    }
}

pub struct Engine {
    pub(crate) events: TaskEvents,
    pub(crate) bt: crate::bt::Registry,
    pub(crate) ed2k: crate::ed2k::Registry,
    pub(crate) archived: HashMap<TaskId, crate::storage::Archived>,
    tasks: HashMap<TaskId, Task>,
    keys: HashMap<TaskKey, TaskId>,
    global_share_disabled: bool,
    bandwidth: Bandwidth,
}

impl Default for Engine {
    fn default() -> Self {
        Self {
            events: Default::default(),
            bt: Default::default(),
            ed2k: Default::default(),
            archived: HashMap::new(),
            tasks: HashMap::new(),
            keys: HashMap::new(),
            global_share_disabled: false,
            bandwidth: Bandwidth::new(),
        }
    }
}

impl Drop for Engine {
    fn drop(&mut self) {
        for task in self.tasks.values() {
            task.stop();
        }
    }
}

impl Engine {
    pub fn bandwidth(&self) -> Bandwidth {
        self.bandwidth.clone()
    }

    /// 接收已解析的对象。重复添加不改变原任务的暂停和分享意图。
    pub fn add(&mut self, key: TaskKey, size: u64, paused: bool) -> Result<TaskId, Error> {
        self.add_with_id(key, size, paused, None)
    }

    pub(crate) fn add_with_id(
        &mut self,
        key: TaskKey,
        size: u64,
        paused: bool,
        assigned: Option<TaskId>,
    ) -> Result<TaskId, Error> {
        if key.fingerprint.is_empty() || key.destination.is_empty() {
            return Err(Error::InvalidInput);
        }
        if let Some(&id) = self.keys.get(&key) {
            let task = self.task_mut(id)?;
            return if task.size == size {
                Ok(id)
            } else {
                Err(Error::Conflict)
            };
        }
        static NEXT: AtomicI64 = AtomicI64::new(1);
        let id = if let Some(id) = assigned {
            if self.tasks.contains_key(&id) {
                return Err(Error::Conflict);
            }
            id
        } else {
            TaskId(
                0,
                NEXT.try_update(Ordering::Relaxed, Ordering::Relaxed, |n| n.checked_add(1))
                    .map_err(|_| Error::IdExhausted)?,
            )
        };
        self.keys.insert(key.clone(), id);
        self.tasks.insert(
            id,
            Task {
                managed: None,
                deferred_completion: None,
                needs_prepare: false,
                stream_end: None,
                http_length: None,
                purging: false,
                key,
                size,
                paused,
                deleting: false,
                manual_stop: false,
                global_share_disabled: self.global_share_disabled,
                progress: Arc::default(),
                verified: Ranges::default(),
                verified_by_part: Box::default(),
                authorized: Ranges::default(),
                offline: false,
                clock_blocked: false,
                durable: Ranges::default(),
                finalizing: false,
                down: Generation::default(),
                up: Generation::default(),
            },
        );
        Ok(id)
    }

    fn task_mut(&mut self, id: TaskId) -> Result<&mut Task, Error> {
        let task = self.tasks.get_mut(&id).ok_or(Error::Missing)?;
        if task.deleting {
            return Err(Error::Deleting);
        }
        Ok(task)
    }

    pub fn snapshot(&self, id: TaskId) -> Result<Snapshot, Error> {
        if let Some(row) = self.archived.get(&id) {
            let mut task = row.view.task;
            if task.protocol != Protocol::Http && self.global_share_disabled {
                task.share = Share::Stopped;
            }
            return Ok(task);
        }
        Ok(self.tasks.get(&id).ok_or(Error::Missing)?.snapshot())
    }

    pub(crate) fn recovery_blocked(&self, id: TaskId) -> Result<bool, Error> {
        if self.archived.contains_key(&id) {
            return Ok(false);
        }
        let task = self.tasks.get(&id).ok_or(Error::Missing)?;
        Ok(task.deferred_completion.is_some())
    }

    /// 策略暂停只取消现有工作，保留用户对单个任务的意图。
    pub(crate) fn interrupt(&mut self, protocol: Option<Protocol>) {
        for (&id, task) in &mut self.tasks {
            if protocol.is_none_or(|p| task.key.protocol == p) {
                task.needs_prepare |= task.managed.is_some() || task.durable.bytes > 0;
                task.stop();
                if task.key.protocol == Protocol::Bt {
                    self.bt.drop_partial(id);
                }
            }
        }
    }

    /// 入队前以及获得名额时都要检查，排队期间策略和校验范围可能改变。
    pub(crate) fn check_work(&self, id: TaskId, upload: Option<&Range<u64>>) -> Result<(), Error> {
        if let Some(row) = self.archived.get(&id) {
            return Err(match upload {
                _ if row.view.task.paused => Error::Paused,
                None => Error::Completed,
                Some(_) if row.view.task.protocol == Protocol::Http => Error::Unsupported,
                Some(_) => Error::SharingStopped,
            });
        }
        let task = self.tasks.get(&id).ok_or(Error::Missing)?;
        if task.deleting {
            return Err(Error::Deleting);
        }
        if task.finalizing {
            return Err(Error::Draining);
        }
        task.require_recovery()?;
        if task.paused {
            return Err(Error::Paused);
        }
        if let Some(range) = upload {
            if task.key.protocol == Protocol::Http {
                return Err(Error::Unsupported);
            }
            if task.sharing_stopped() || task.offline || task.progress.lock().unwrap().reached() {
                return Err(Error::SharingStopped);
            }
            if range.is_empty()
                || !task.authorized.contains(range)
                || !task.verified.contains(range)
            {
                return Err(Error::NotVerified);
            }
        } else if !task.needs_prepare && task.progress.lock().unwrap().completed_size.is_some() {
            return Err(Error::Completed);
        }
        Ok(())
    }

    pub fn pause(&mut self, id: TaskId) -> Result<(), Error> {
        let task = self.task_mut(id)?;
        task.needs_prepare |= task.managed.is_some() || task.durable.bytes > 0;
        task.paused = true;
        task.update_service(false);
        task.stop();
        if task.key.protocol == Protocol::Bt {
            self.bt.drop_partial(id);
        }
        Ok(())
    }

    pub fn resume(&mut self, id: TaskId) -> Result<(), Error> {
        let task = self.task_mut(id)?;
        task.require_recovery()?;
        if task.paused && (task.up.draining() || task.down.draining()) {
            return Err(Error::Draining);
        }
        task.paused = false;
        task.update_service(true);
        Ok(())
    }

    /// 删除沿用暂停的停机入口，保持手动分享与倍率设置不变。删除方式仅在排空本轮读写期间保留。
    pub(crate) fn begin_removal(&mut self, id: TaskId, purge: bool) -> Result<(), Error> {
        if let Some(row) = self.archived.get_mut(&id) {
            if row.view.task.deleting {
                return Err(Error::Deleting);
            }
            row.view.task.deleting = true;
            return Ok(());
        }
        let task = self.tasks.get(&id).ok_or(Error::Missing)?;
        if task.deleting {
            return if task.purging == purge {
                Ok(())
            } else {
                Err(Error::Deleting)
            };
        }
        self.pause(id)?;
        let task = self.task_mut(id)?;
        task.deleting = true;
        task.purging = purge;
        Ok(())
    }

    pub(crate) fn ensure_drained(&self, id: TaskId) -> Result<(), Error> {
        if self.archived.contains_key(&id) {
            return Ok(());
        }
        let task = self.tasks.get(&id).ok_or(Error::Missing)?;
        if task.down.busy() || task.up.busy() {
            return Err(Error::Draining);
        }
        Ok(())
    }

    pub(crate) fn cancel_unstarted_removal(&mut self, id: TaskId) -> Result<(), Error> {
        if let Some(row) = self.archived.get_mut(&id) {
            row.view.task.deleting = false;
            return Ok(());
        }
        let task = self.tasks.get_mut(&id).ok_or(Error::Missing)?;
        task.deleting = false;
        task.purging = false;
        Ok(())
    }

    /// 单写者在排空后禁止新凭证，持久化控制器只在删除事务成功后回收实例。
    pub(crate) fn finish_removal(&mut self, id: TaskId) {
        debug_assert!(self.ensure_drained(id).is_ok());
        if self.archived.remove(&id).is_some() {
            self.keys.retain(|_, owner| *owner != id);
            registry::trim(&mut self.archived);
        }
        if let Some(task) = self.tasks.remove(&id) {
            debug_assert!(task.deleting);
            self.keys.remove(&task.key);
        }
        registry::trim(&mut self.keys);
        registry::trim(&mut self.tasks);
        self.bandwidth.forget(id);
    }

    /// 仅移除内存记录。正在执行的作业释放所有句柄后再次调用即可完成。
    pub fn remove(&mut self, id: TaskId) -> Result<(), Error> {
        self.begin_removal(id, false)?;
        self.ensure_drained(id)?;
        self.finish_removal(id);
        Ok(())
    }

    pub(crate) fn global_sharing(&self) -> bool {
        !self.global_share_disabled
    }

    /// 全局许可与任务手动停止分别生效。切换后由控制器重新计算服务时间和上传准入。
    pub(crate) fn set_global_sharing(&mut self, enabled: bool) {
        self.global_share_disabled = !enabled;
        for task in self.tasks.values_mut() {
            task.global_share_disabled = !enabled;
            if !enabled {
                task.up.stop();
            }
        }
        self.bandwidth.sharing_changed();
    }

    pub fn set_sharing(&mut self, id: TaskId, enabled: bool) -> Result<(), Error> {
        let task = self.task_mut(id)?;
        if task.key.protocol == Protocol::Http {
            return Err(Error::Unsupported);
        }
        task.manual_stop = !enabled;
        task.update_service(true);
        if !enabled {
            task.up.stop();
        }
        self.bandwidth.sharing_changed();
        Ok(())
    }

    pub fn set_policy(&mut self, id: TaskId, policy: SharePolicy) -> Result<(), Error> {
        let task = self.task_mut(id)?;
        if task.key.protocol == Protocol::Http {
            return Err(Error::Unsupported);
        }
        let reached = {
            let mut p = task.progress.lock().unwrap();
            p.service(false);
            p.policy = policy;
            p.reached()
        };
        task.update_service(true);
        if reached {
            task.up.stop();
        }
        self.bandwidth.sharing_changed();
        Ok(())
    }

    pub fn download(&mut self, id: TaskId) -> Result<Run, Error> {
        self.open(id, None)
    }

    pub fn upload(&mut self, id: TaskId, range: Range<u64>) -> Result<Run, Error> {
        self.open(id, Some(range))
    }

    /// 由受信任的校验层提交已验证且已授权的范围。网络收包本身不得调用。
    pub fn verified(&mut self, run: &Run, range: Range<u64>) -> Result<(), Error> {
        let t = self.current_download(run)?;
        if t.managed.is_some() {
            return Err(Error::Unsupported);
        }
        if range.is_empty() || range.end > t.size {
            return Err(Error::InvalidInput);
        }
        if t.key.protocol != Protocol::Http {
            t.authorized.insert(range.clone());
        }
        let before = t.verified.bytes;
        t.verified.insert(range);
        if before != t.verified.bytes {
            run.events.publish();
        }
        Ok(())
    }

    pub fn complete(&mut self, run: &Run) -> Result<(), Error> {
        let t = self.current_download(run)?;
        if Some(t.verified.bytes) != t.selected_size() {
            return Err(Error::NotVerified);
        }
        Self::mark_complete(t);
        Ok(())
    }

    fn mark_complete(t: &Task) {
        t.down.stop();
        let reached = {
            let mut p = t.progress.lock().unwrap();
            p.completed_size = t.selected_size();
            p.completed_at_ms.get_or_insert_with(now_ms);
            p.reached()
        };
        t.update_service(true);
        if reached {
            t.up.stop();
        }
    }
}

mod content;
mod recovery;
pub(crate) use recovery::completed_share;
mod service;

impl Engine {
    pub(crate) fn media_available(
        &self,
        id: TaskId,
        path: &std::path::Path,
        offset: u64,
    ) -> Result<u64, Error> {
        let task = self.tasks.get(&id).ok_or(Error::Missing)?;
        if task.deleting {
            return Err(Error::Deleting);
        }
        let disk = task.managed.as_ref().ok_or(Error::Missing)?;
        let part = disk
            .manifest
            .parts
            .iter()
            .find(|part| part.selected && part.file.as_ref().is_some_and(|f| f.path == path))
            .ok_or(Error::Stale)?;
        let start = part
            .span
            .start
            .checked_add(offset)
            .filter(|pos| *pos < part.span.end)
            .ok_or(Error::InvalidInput)?;
        let count = if task.key.protocol == Protocol::Http {
            disk.http_available(start)?
        } else {
            task.verified.available_from(start)
        };
        Ok(count.min(part.span.end - start))
    }
}

pub(crate) fn now_ms() -> u64 {
    std::time::SystemTime::now()
        .duration_since(std::time::UNIX_EPOCH)
        .unwrap_or_default()
        .as_millis() as u64
}
