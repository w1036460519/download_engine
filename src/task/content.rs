//! 校验、用户进度及可分享范围互相独立。跨文件片按整片授权，再按真实文件计量。
use super::*;
use crate::storage::{Layout, Managed, StreamEnd};

impl Task {
    pub(super) fn selected_size(&self) -> Option<u64> {
        match &self.managed {
            Some(disk) if disk.manifest.stream() => {
                self.stream_end.map(|end| end.length).or(self.http_length)
            }
            Some(disk) => Some(disk.manifest.selected),
            None if crate::integrity::magnet_key(&self.key) => None,
            None => Some(self.size),
        }
    }

    pub(super) fn accept_unit(&mut self, range: Range<u64>) {
        if let Some(disk) = &self.managed {
            let grant = disk.manifest.eligible(range.clone());
            for (part, span) in disk.manifest.slices(range) {
                if !part.selected {
                    continue;
                }
                self.verified.insert(span.clone());
                self.durable.insert(span.clone());
                if grant && part.share {
                    self.authorized.insert(span);
                }
            }
        } else {
            self.verified.insert(range.clone());
            self.durable.insert(range.clone());
            if self.key.protocol != Protocol::Http {
                self.authorized.insert(range);
            }
        }
    }
}

impl Engine {
    // Server 和 Kad 共用同一授权。只有已落盘的校验片可以发布，末片提交后等待完成策略决议。
    pub(crate) fn ed2k_access(
        &self,
        id: TaskId,
        size: u64,
        online: bool,
    ) -> (bool, Option<crate::model::Coverage>) {
        if !online || size == 0 {
            return (false, None);
        }
        let Some((durable, complete)) = self.ed2k_progress(id) else {
            return (false, None);
        };
        let allowed = |dir| self.check_channel(id, dir) == Ok(Protocol::Ed2k);
        let query = durable < size && allowed(Direction::Download);
        let publish = durable > 0
            && (durable < size || (complete && durable == size))
            && allowed(Direction::Upload);
        (
            query,
            publish.then_some(if complete && durable == size {
                crate::model::Coverage::Complete
            } else {
                crate::model::Coverage::Partial
            }),
        )
    }

    fn ed2k_progress(&self, id: TaskId) -> Option<(u64, bool)> {
        let task = self.tasks.get(&id)?;
        if task.key.protocol != Protocol::Ed2k || task.managed.is_none() {
            return None;
        }
        let complete = task.progress.lock().unwrap().completed_size.is_some();
        Some((task.durable.bytes, complete))
    }

    pub(crate) fn http_output(&self, id: TaskId) -> Result<std::path::PathBuf, Error> {
        let t = self.tasks.get(&id).ok_or(Error::Missing)?;
        let disk = t
            .managed
            .as_ref()
            .filter(|d| d.manifest.stream())
            .ok_or(Error::Unsupported)?;
        Ok(disk
            .manifest
            .files()
            .next()
            .ok_or(Error::InvalidStore)?
            .path
            .clone())
    }

    // 暂停时也能核对重启后补回的地址。此处不创建文件，也不发起网络工作。
    pub(crate) fn check_http(&self, id: TaskId, fingerprint: &str) -> Result<(), Error> {
        let t = self.tasks.get(&id).ok_or(Error::Missing)?;
        if t.deleting {
            return Err(Error::Deleting);
        }
        if t.key.protocol != Protocol::Http
            || t.key.fingerprint != fingerprint
            || !t.managed.as_ref().is_some_and(|m| m.manifest.stream())
        {
            return Err(Error::InvalidInput);
        }
        t.require_recovery()
    }

    // 元数据阶段也持有本轮撤销信号。同一 HTTP 任务只能由一个单源驱动推进。
    pub(crate) fn http_probe(&mut self, id: TaskId, fingerprint: &str) -> Result<Run, Error> {
        self.check_http(id, fingerprint)?;
        if self.task_mut(id)?.down.busy() {
            return Err(Error::Busy);
        }
        self.download(id)
    }

    pub(crate) fn begin_http_body(
        &mut self,
        run: &Run,
        offset: u64,
        length: Option<u64>,
    ) -> Result<(), Error> {
        let t = self.current_download(run)?;
        if !t.managed.as_ref().is_some_and(|m| m.manifest.stream()) {
            return Err(Error::InvalidInput);
        }
        if offset == 0 {
            t.durable = Ranges::default();
            t.verified = Ranges::default();
            t.http_length = length;
        } else if length != t.http_length
            || !length.is_some_and(|n| offset < n)
            || t.durable.bytes != offset
            || !t.durable.contains(&(0..offset))
        {
            return Err(Error::Conflict);
        }
        Ok(())
    }
    // 通道准入仅检查方向和运行意图。上传正文仍须逐次通过区间授权及文件版本复核。
    pub(crate) fn check_channel(
        &self,
        id: TaskId,
        direction: Direction,
    ) -> Result<Protocol, Error> {
        let t = self.tasks.get(&id).ok_or(Error::Missing)?;
        if direction == Direction::Download {
            self.check_work(id, None)?;
        } else {
            if t.deleting {
                return Err(Error::Deleting);
            }
            if t.finalizing {
                return Err(Error::Draining);
            }
            t.require_recovery()?;
            if t.paused {
                return Err(Error::Paused);
            }
            if t.key.protocol == Protocol::Http {
                return Err(Error::Unsupported);
            }
            if t.offline || t.manual_stop || t.progress.lock().unwrap().reached() {
                return Err(Error::SharingStopped);
            }
            if t.managed.as_ref().is_some_and(|d| d.revoked()) {
                return Err(Error::FileChanged);
            }
            if t.authorized.bytes == 0 {
                return Err(Error::NotVerified);
            }
        }
        Ok(t.key.protocol)
    }

    pub(crate) fn duplicate(
        &self,
        key: &TaskKey,
        layout: Option<&Layout>,
    ) -> Result<Option<TaskId>, Error> {
        let Some(id) = self.keys.get(key) else {
            return Ok(None);
        };
        let t = self.tasks.get(id).ok_or(Error::Missing)?;
        if t.deleting {
            return Err(Error::Deleting);
        }
        if t.managed.as_ref().map(|disk| &disk.manifest.layout) != layout {
            return Err(Error::Conflict);
        }
        Ok(Some(*id))
    }

    pub(crate) fn magnet_id(&self, key: &TaskKey) -> Result<Option<TaskId>, Error> {
        if !crate::integrity::magnet_key(key) {
            return Err(Error::InvalidInput);
        }
        let id = self.keys.get(key).copied();
        if let Some(id) = id
            && self.tasks.get(&id).ok_or(Error::Missing)?.deleting
        {
            return Err(Error::Deleting);
        }
        Ok(id)
    }

    // 改选可能改变首个输出。显式恢复已有实例时按原始种子身份及整个当前布局核对。
    pub(crate) fn match_torrent(
        &self,
        id: TaskId,
        key: &TaskKey,
        layout: Option<&Layout>,
    ) -> Result<Option<TaskId>, Error> {
        let task = self.tasks.get(&id).ok_or(Error::Missing)?;
        if key.fingerprint != task.key.fingerprint || task.key.protocol != Protocol::Bt {
            return Err(Error::Conflict);
        }
        self.duplicate(&task.key, layout)
    }

    pub(crate) fn begin_selection(&mut self, id: TaskId) -> Result<(), Error> {
        let task = self.task_mut(id)?;
        task.require_recovery()?;
        if !task
            .managed
            .as_ref()
            .is_some_and(|d| matches!(d.manifest.layout, Layout::Torrent { .. }))
        {
            return Err(Error::Unsupported);
        }
        task.finalizing = true;
        task.stop();
        Ok(())
    }

    pub(crate) fn end_selection(
        &mut self,
        id: TaskId,
        result: Option<crate::storage::RecoveredTask>,
    ) -> Result<(), Error> {
        let registry = self.bt.clone();
        let task = self.task_mut(id)?;
        task.finalizing = false;
        let Some(recovered) = result else {
            return Ok(());
        };
        let disk = recovered.managed.ok_or(Error::InvalidStore)?;
        registry.reselect(id, &disk.manifest, &recovered.ranges);
        task.managed = Some(disk);
        task.authorized = Ranges::default();
        task.durable = Ranges::default();
        task.verified = Ranges::default();
        for range in recovered.ranges {
            task.accept_unit(range);
        }
        task.progress.lock().unwrap().completed_size =
            recovered.state.completed.then_some(task.durable.bytes);
        Ok(())
    }

    pub(crate) fn needs_binding(
        &self,
        id: TaskId,
        key: &TaskKey,
        fingerprint: &str,
        layout: &Layout,
    ) -> Result<bool, Error> {
        if self.magnet_id(key)? != Some(id) {
            return Err(Error::Missing);
        }
        if !matches!(layout, Layout::Files(_) | Layout::Torrent { .. })
            || crate::integrity::ProofKind::parse(fingerprint).is_none()
        {
            return Err(Error::InvalidInput);
        }
        let task = self.tasks.get(&id).ok_or(Error::Missing)?;
        if let Some(disk) = &task.managed {
            if disk.manifest.bt_binding.as_deref() != Some(fingerprint)
                || &disk.manifest.layout != layout
            {
                return Err(Error::Conflict);
            }
            return Ok(false);
        }
        Ok(true)
    }

    pub(crate) fn attach(&mut self, id: TaskId, disk: Managed) -> Result<(), Error> {
        let task = self.task_mut(id)?;
        task.size = disk.manifest.length;
        task.managed = Some(Arc::new(disk));
        Ok(())
    }

    pub(crate) fn begin_purge(&mut self, id: TaskId) -> Result<(), Error> {
        let t = self.tasks.get_mut(&id).ok_or(Error::Missing)?;
        if t.deleting && !t.purging {
            return Err(Error::Deleting);
        }
        t.purging = true;
        t.deleting = true;
        t.stop();
        Ok(())
    }

    pub(crate) fn current_disk(&self, id: TaskId) -> Option<&Arc<Managed>> {
        self.tasks.get(&id)?.managed.as_ref()
    }

    pub(crate) fn has_parts(&self, id: TaskId) -> bool {
        self.tasks
            .get(&id)
            .and_then(|t| t.managed.as_ref())
            .is_some_and(|d| d.manifest.cross_file.is_some())
    }

    pub(crate) fn purging(&self, id: TaskId) -> bool {
        self.tasks.get(&id).is_some_and(|t| t.purging)
    }

    pub(crate) fn finish_managed(
        &mut self,
        run: &Run,
        end: Option<StreamEnd>,
    ) -> Result<(), Error> {
        let t = self.current_download(run)?;
        let disk = t.managed.as_ref().ok_or(Error::Unsupported)?;
        if disk.revoked() {
            return Err(Error::FileChanged);
        }
        if disk.manifest.stream() != end.is_some() {
            return Err(Error::InvalidInput);
        }
        if let Some(end) = end {
            if t.http_length.is_some_and(|expected| end.length != expected) {
                return Err(Error::NotVerified);
            }
            t.stream_end = Some(end);
            if end.length > 0 {
                t.accept_unit(0..end.length);
            }
        }
        self.complete(run)
    }
}
