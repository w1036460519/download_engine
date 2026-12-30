//! 校验、用户进度及可分享范围互相独立。跨文件片按整片授权，再按真实文件计量。
use super::*;
use crate::storage::{Entry, Layout, Managed, StreamEnd};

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
            for (index, part, span) in disk.manifest.indexed_slices(range) {
                if !part.selected {
                    continue;
                }
                let before = self.verified.bytes;
                self.verified.insert(span.clone());
                // 只累计当前文件的新增覆盖量。重复回执、填充和 .parts 中未选文件的内容不计入。
                if matches!(disk.manifest.layout, Layout::Torrent { .. }) {
                    if self.verified_by_part.is_empty() {
                        self.verified_by_part =
                            vec![0; disk.manifest.parts.len()].into_boxed_slice();
                    }
                    self.verified_by_part[index] += self.verified.bytes - before;
                }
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

    pub(crate) fn single_output(
        &self,
        id: TaskId,
        protocol: Protocol,
    ) -> Result<std::path::PathBuf, Error> {
        let task = self.tasks.get(&id).ok_or(Error::Missing)?;
        if task.key.protocol != protocol {
            return Err(Error::Unsupported);
        }
        let disk = task.managed.as_ref().ok_or(Error::Unsupported)?;
        let file = match protocol {
            Protocol::Http if disk.manifest.stream() => disk.manifest.files().next(),
            Protocol::Ed2k => disk.manifest.single(),
            _ => return Err(Error::Unsupported),
        };
        Ok(file.ok_or(Error::InvalidStore)?.path.clone())
    }

    // 暂停时也能核对重启后补回的地址。此处不创建文件，也不发起网络工作。
    pub(crate) fn check_http(&self, id: TaskId, fingerprint: &str) -> Result<(), Error> {
        let t = self.tasks.get(&id).ok_or(Error::Missing)?;
        if t.deleting {
            return Err(Error::Deleting);
        }
        if t.key.protocol != Protocol::Http
            || fingerprint != t.key.fingerprint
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
        restart: bool,
        length: Option<u64>,
    ) -> Result<(), Error> {
        let t = self.current_download(run)?;
        let disk = t
            .managed
            .as_ref()
            .filter(|m| m.manifest.stream())
            .ok_or(Error::InvalidInput)?;
        if restart {
            // 只有开始完整新表示时才清空。首片从零重试也可能已有其他片的断点。
            disk.discard_http()?;
            t.durable = Ranges::default();
            t.verified = Ranges::default();
            t.http_length = length;
        } else if length != t.http_length || length.is_none() {
            return Err(Error::Conflict);
        }
        Ok(())
    }

    /// 暂停中旧凭证已撤销，但在最后一个作业释放下载名额前仍允许提交该文件的刷盘结果。
    pub(crate) fn accept_http(
        &mut self,
        id: TaskId,
        layout: &crate::http::HttpLayout,
    ) -> Result<(), Error> {
        let task = self.task_mut(id)?;
        for p in &layout.pieces {
            if p.next > p.start {
                task.accept_unit(p.start..p.next);
            }
        }
        self.events.publish();
        Ok(())
    }

    // 通道准入仅检查方向和运行意图。上传正文仍须逐次通过区间授权。
    pub(crate) fn check_channel(
        &self,
        id: TaskId,
        direction: Direction,
    ) -> Result<Protocol, Error> {
        let t = self.tasks.get(&id).ok_or(Error::Missing)?;
        if t.needs_prepare && !t.paused {
            return Err(Error::Draining);
        }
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
            if t.offline || t.sharing_stopped() || t.progress.lock().unwrap().reached() {
                return Err(Error::SharingStopped);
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

    // 仅显式恢复已有实例时接受已分配的编号路径。新建与查回执仍按请求路径判重。
    pub(crate) fn match_ed2k(
        &self,
        id: TaskId,
        key: &TaskKey,
        mut layout: Layout,
    ) -> Result<Option<TaskId>, Error> {
        let task = self.tasks.get(&id).ok_or(Error::Missing)?;
        if task.key.protocol != Protocol::Ed2k || task.key.fingerprint != key.fingerprint {
            return Err(Error::Conflict);
        }
        if task.key.destination != key.destination {
            let Layout::Files(entries) = &mut layout else {
                return Err(Error::Conflict);
            };
            let [Entry::Selected { path, .. }] = entries.as_mut_slice() else {
                return Err(Error::Conflict);
            };
            if path.to_str() != Some(key.destination.as_str())
                || *path != self.single_output(id, Protocol::Ed2k)?
            {
                return Err(Error::Conflict);
            }
            // 只归一化已核对的真实路径，其余布局字段仍须与建档时完全一致。
            *path = task.key.destination.clone().into();
        }
        self.duplicate(&task.key, Some(&layout))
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

    /// 内容和路径没有变化时保留当前调度与读写凭证，不打断正在下载的片。
    pub(crate) fn begin_selection(
        &mut self,
        id: TaskId,
        outputs: &[Option<std::path::PathBuf>],
    ) -> Result<bool, Error> {
        let task = self.task_mut(id)?;
        task.require_recovery()?;
        let Some(Layout::Torrent { entries, .. }) =
            task.managed.as_ref().map(|d| &d.manifest.layout)
        else {
            return Err(Error::Unsupported);
        };
        let mut requested = outputs.iter();
        let mut same = true;
        for entry in entries {
            let current = match entry {
                Entry::Selected { path, .. } => Some(path),
                Entry::Skip(_) => None,
                Entry::Padding(_) => continue,
                Entry::Private { .. } => return Err(Error::InvalidStore),
            };
            same &= current == requested.next().ok_or(Error::InvalidInput)?.as_ref();
        }
        if requested.next().is_some() || outputs.iter().all(Option::is_none) {
            return Err(Error::InvalidInput);
        }
        if same {
            return Ok(false);
        }
        task.finalizing = true;
        task.stop();
        Ok(true)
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
        if recovered.state.id != id || task.managed.is_some() != recovered.managed.is_some() {
            return Err(Error::InvalidStore);
        }
        if task.key.protocol == Protocol::Bt
            && let Some(disk) = &recovered.managed
        {
            registry.reselect(id, &disk.manifest, &recovered.ranges);
        }
        task.deferred_completion = recovered
            .blocked
            .map(|reason| (reason, recovered.state.completed));
        task.stream_end = recovered.state.stream_end;
        task.http_length = recovered.state.http_length;
        task.managed = recovered.managed;
        task.authorized = Ranges::default();
        task.durable = Ranges::default();
        task.verified = Ranges::default();
        task.verified_by_part = Box::default();
        for range in recovered.ranges {
            task.accept_unit(range);
        }
        let complete = recovered.blocked.is_none()
            && recovered.state.completed
            && Some(task.durable.bytes) == task.selected_size();
        let mut progress = task.progress.lock().unwrap();
        progress.completed_size = complete.then_some(task.durable.bytes);
        progress.completed_at_ms = recovered.state.completed_at_ms;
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

    pub(crate) fn attach(
        &mut self,
        id: TaskId,
        disk: Managed,
    ) -> Result<Vec<crate::storage::Unit>, Error> {
        let reused = disk.reused_units()?;
        let task = self.task_mut(id)?;
        task.size = disk.manifest.length;
        task.needs_prepare = task.paused;
        task.managed = Some(Arc::new(disk));
        for unit in &reused {
            task.accept_unit(unit.range.clone());
        }
        Ok(reused)
    }

    pub(crate) fn current_disk(&self, id: TaskId) -> Option<&Arc<Managed>> {
        self.tasks.get(&id)?.managed.as_ref()
    }

    /// 同一次控制器查询内借用清单与进度，避免改选前后的文件索引错配。
    pub(crate) fn bt_manifest(&self, id: TaskId) -> Result<(&Managed, &[u64]), Error> {
        let task = self.tasks.get(&id).ok_or(Error::Missing)?;
        let disk = task.managed.as_ref().ok_or(Error::Missing)?;
        Ok((disk, &task.verified_by_part))
    }

    pub(crate) fn finish_managed(
        &mut self,
        run: &Run,
        end: Option<StreamEnd>,
    ) -> Result<(), Error> {
        let t = self.current_download(run)?;
        let disk = t.managed.as_ref().ok_or(Error::Unsupported)?;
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
