//! 每个实例的输入和任务在同一事务提交。重启时只使用该实例的输入与当前授权清单。
use super::{
    Error, Protocol, Service, Source, TaskId, TaskInput, bt_error,
    context::{Kind, TaskContext},
    decode, http_error,
};
use download_kernel::{
    Download, Share, SharePolicy,
    controller::Command,
    runtime::{BtState, DriverState, Ed2kState, HttpState, TaskStatus, TrackerInput},
};
use serde::{Deserialize, Serialize};
use serde_json::Value;
use std::{
    path::PathBuf,
    time::{SystemTime, UNIX_EPOCH},
};

#[derive(Deserialize)]
#[serde(deny_unknown_fields)]
struct Add {
    link: Option<String>,
    directory: Option<PathBuf>,
    source: Option<Source>,
    #[serde(default)]
    paused: bool,
    announce_after_complete: Option<bool>,
    share_ratio: Option<u64>,
    #[serde(default)]
    trackers: Vec<String>,
}

#[derive(Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub(super) struct Record<S = Source> {
    pub(super) source: S,
    pub(super) created: u64,
    #[serde(default, skip_serializing_if = "Vec::is_empty")]
    trackers: Vec<String>,
    announce_after_complete: Option<bool>,
}

impl Add {
    fn context(self) -> Result<TaskContext, Error> {
        match (self.source, self.link, self.directory) {
            (None, Some(raw), Some(root)) => TaskContext::from_link(&raw, root),
            (Some(source), None, None) => TaskContext::from_source(source),
            _ => Err(Error::InvalidInput),
        }
    }
}

fn awaiting(driver: DriverState) -> bool {
    matches!(
        driver,
        DriverState::Http(HttpState::AwaitingSource)
            | DriverState::Bt(BtState::AwaitingSource)
            | DriverState::Ed2k(Ed2kState::AwaitingSource)
    )
}

impl Service {
    pub(in crate::api) async fn add(
        &self,
        body: &[u8],
        torrent: Option<download_kernel::bt::Torrent>,
    ) -> Result<Value, Error> {
        let mut request: Add = decode(body)?;
        let paused = request.paused;
        let announce = request.announce_after_complete;
        let ratio = request.share_ratio;
        let mut trackers = std::mem::take(&mut request.trackers);
        let source = request.context()?;
        if let Source::ImportedTorrent(r) = &source {
            let meta = torrent.as_ref().ok_or(Error::InvalidInput)?;
            if meta.preview_fingerprint() != Some(&r.fingerprint) {
                return Err(Error::Conflict);
            }
            super::imports::selection_flags(meta, &r.selected)?;
        }
        let kind = source.kind();
        if kind != Kind::Magnet {
            trackers.clear();
        }
        if trackers.len() > 4096 {
            return Err(Error::InvalidInput);
        }
        if announce.is_some() && matches!(source, Source::Http { .. } | Source::Ed2k { .. }) {
            return Err(Error::InvalidInput);
        }
        let policy = if matches!(source, Source::Http { .. }) {
            None
        } else {
            ratio.map(|n| {
                std::num::NonZeroU64::new(n).map_or(SharePolicy::Unlimited, SharePolicy::Ratio)
            })
        };
        if let Some(id) = source.find(&self.kernel.management()).await? {
            if let Source::ImportedTorrent(request) = &source {
                let Source::ImportedTorrent(saved) = self.saved_context(id).await? else {
                    return Err(Error::InvalidStore);
                };
                // 同一个预览请求号只能重试原件和原目录，不能拿它给另一份种子改配置。
                if saved.fingerprint != request.fingerprint || saved.directory != request.directory
                {
                    return Err(Error::Conflict);
                }
                self.reselect_locked(id, None, request.selected.clone())
                    .await?;
            }
            self.merge_existing(id, &source, policy, trackers, announce)
                .await?;
            self.changes.lock().await.notify(id);
            return self.added(kind, id).await;
        }
        let mut replace = None;
        if let Some((id, previous)) = self.same_bt_resource(&source, torrent.as_ref()).await? {
            if previous.directory() == source.directory()
                && !(kind == Kind::Torrent
                    && self
                        .kernel
                        .management()
                        .snapshot(id)
                        .await?
                        .task
                        .selected_size
                        .is_none())
            {
                if let Source::ImportedTorrent(r) = &source {
                    self.reselect_locked(id, None, r.selected.clone()).await?;
                }
                self.merge_existing(id, &previous, policy, trackers, announce)
                    .await?;
                self.changes.lock().await.notify(id);
                return self.added(kind, id).await;
            }
            // 目录有变，或者手动导入种子补全尚未拿到文件清单的磁链。
            replace = Some(id);
        }
        let record = Record {
            created: SystemTime::now()
                .duration_since(UNIX_EPOCH)
                .unwrap_or_default()
                .as_millis() as u64,
            source,
            trackers,
            announce_after_complete: announce,
        };
        let input = TaskInput {
            data: serde_json::to_vec(&record).map_err(|_| Error::InvalidInput)?,
            policy,
        };
        if input.data.len() > TaskInput::MAX_BYTES {
            return Err(Error::InvalidInput);
        }
        let id = self
            .attach(
                record.source,
                None,
                paused,
                announce,
                Some(input),
                replace,
                torrent,
            )
            .await?;
        let appended = self.append_trackers(id, record.trackers, true).await;
        self.changes.lock().await.notify(id);
        appended?;
        self.added(kind, id).await
    }

    async fn merge_existing(
        &self,
        id: TaskId,
        context: &TaskContext,
        policy: Option<SharePolicy>,
        trackers: Vec<String>,
        announce: Option<bool>,
    ) -> Result<(), Error> {
        let m = self.kernel.management();
        let task = m.snapshot(id).await?.task;
        if task.deleting {
            return Err(Error::Deleting);
        }
        if !trackers.is_empty() || announce.is_some() {
            self.merge_trackers(id, context, trackers, announce).await?;
        }
        if let Some(policy) = policy
            && policy != task.policy
        {
            m.submit(Command::Policy(id, policy)).await?.wait().await?;
        }
        Ok(())
    }

    async fn merge_trackers(
        &self,
        id: TaskId,
        context: &TaskContext,
        trackers: Vec<String>,
        announce: Option<bool>,
    ) -> Result<Value, Error> {
        let source = match context {
            Source::PublicMagnet { uri, directory } => TrackerInput::Magnet(&uri.parsed, directory),
            Source::ImportedTorrent(r) => TrackerInput::Import(&r.request),
            _ => return Err(Error::InvalidInput),
        };
        let client = self
            .sources
            .public
            .as_ref()
            .and_then(|cfg| cfg.tracker.clone());
        let update = self
            .kernel
            .merge_bt_trackers(id, source, client, trackers, announce)
            .await
            .map_err(bt_error)?;
        let result = super::value(update)?;
        self.tracker_updates.lock().await.insert(id, result.clone());
        Ok(result)
    }

    // 已暂停或尚未调度的任务不一定存在网络驱动，更新站点不需要为此启动下载。
    pub(in crate::api) async fn update_trackers(
        &self,
        id: TaskId,
        urls: Vec<String>,
        announce: Option<bool>,
    ) -> Result<Value, Error> {
        let _guard = self.adding.lock().await;
        let m = self.kernel.management();
        let task = m.snapshot(id).await?.task;
        if task.deleting {
            return Err(Error::Deleting);
        }
        if task.protocol != Protocol::Bt {
            return Err(Error::Unsupported);
        }
        let data = m.task_input(id).await?.ok_or(Error::InvalidStore)?;
        let record: Record = serde_json::from_slice(&data).map_err(|_| Error::InvalidStore)?;
        let context = TaskContext::from_source(record.source)?;
        let result = self.merge_trackers(id, &context, urls, announce).await?;
        self.changes.lock().await.notify(id);
        Ok(result)
    }

    async fn append_trackers(
        &self,
        id: TaskId,
        urls: Vec<String>,
        report: bool,
    ) -> Result<(), Error> {
        if !urls.is_empty() {
            let update = self.kernel.update_bt_trackers(id, urls, None).await?;
            if report {
                self.tracker_updates
                    .lock()
                    .await
                    .insert(id, super::value(update)?);
            }
        }
        Ok(())
    }

    async fn restore_driver(&self, row: TaskStatus, retry: bool) -> Result<(), Error> {
        let id = row.id;
        let task = row.view.task;
        if task.deleting
            || row.view.recovery_blocked
            || task.paused
            || row.view.global_paused
            || row.view.protocol_paused
        {
            return Ok(());
        }
        if task.download == Download::Completed
            && (task.protocol == Protocol::Http
                || task.shareable == 0
                || matches!(task.share, Share::Stopped | Share::TargetReached))
        {
            return Ok(());
        }
        if retry && matches!(row.driver, DriverState::Http(HttpState::Failed(_))) {
            self.kernel.retry_http(id).await.map_err(http_error)?;
            return Ok(());
        }
        if !awaiting(row.driver)
            && !(retry
                && matches!(
                    row.driver,
                    DriverState::Bt(BtState::Failed(_) | BtState::AwaitingLayout)
                        | DriverState::Ed2k(Ed2kState::Failed(_))
                ))
        {
            return Ok(());
        }
        let data = self
            .kernel
            .management()
            .task_input(id)
            .await?
            .ok_or(Error::InvalidStore)?;
        let record: Record = serde_json::from_slice(&data).map_err(|_| Error::InvalidStore)?;
        if matches!(row.driver, DriverState::Bt(BtState::AwaitingLayout)) {
            if let Source::PublicMagnet { uri, directory } = record.source {
                self.bind_layout(id, uri, directory, true).await?;
            }
            return Ok(());
        }
        self.attach(
            TaskContext::from_source(record.source)?,
            Some(id),
            task.paused,
            record.announce_after_complete,
            None,
            None,
            None,
        )
        .await?;
        self.append_trackers(id, record.trackers, false).await
    }

    async fn schedule_row(&self, row: TaskStatus, retry: bool) -> Result<(), Error> {
        let changed = match self.restore_driver(row, retry).await {
            Err(Error::Closed) => return Err(Error::Closed),
            Err(Error::Missing)
                if self.kernel.management().snapshot(row.id).await == Err(Error::Missing) =>
            {
                false
            }
            Err(error) => {
                tracing::warn!(task = row.id.sequence(), ?error, "恢复任务来源失败");
                self.unavailable.lock().await.insert(row.id)
            }
            Ok(()) => self.unavailable.lock().await.remove(&row.id),
        };
        if changed {
            self.changes.lock().await.notify(row.id);
        }
        Ok(())
    }

    pub(in crate::api) async fn schedule_task(&self, id: TaskId, retry: bool) -> Result<(), Error> {
        match self.kernel.task_status(id).await {
            Ok(row) => {
                // 禁网时只允许显式重置失败驱动。它会停在 Offline，不恢复普通任务或绑定文件。
                if !self.kernel.management().session().await?.online
                    && !(retry
                        && matches!(
                            row.driver,
                            DriverState::Http(HttpState::Failed(_))
                                | DriverState::Bt(BtState::Failed(_))
                                | DriverState::Ed2k(Ed2kState::Failed(_))
                        ))
                {
                    return Ok(());
                }
                self.schedule_row(row, retry).await
            }
            Err(Error::Missing) => Ok(()),
            Err(error) => Err(error),
        }
    }

    // 在调度阶段装载已建档的任务。损坏的来源只影响自己的任务，不重放添加。
    pub(crate) async fn schedule_sources(&self) -> Result<(), Error> {
        let _guard = self.adding.lock().await;
        self.schedule_ready().await
    }

    // 调用方已持有添加/清理锁，防止同一实例被重复绑定。
    pub(in crate::api) async fn schedule_ready(&self) -> Result<(), Error> {
        for row in self.kernel.task_list().await? {
            if !awaiting(row.driver) {
                continue;
            }
            self.schedule_row(row, false).await?;
        }
        Ok(())
    }
}
