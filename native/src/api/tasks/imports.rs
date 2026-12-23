//! 新建使用一次性的预览，恢复和回执核对只读内核已登记的来源及文件。
use super::{Service, bt_error, decode, sources};
use crate::outputs;
use download_kernel::{
    Error, Management, TaskId,
    bt::{Magnet, Torrent},
    runtime::{BtSource, BtState, BtTask},
};
use serde::{Deserialize, Serialize};
use serde_json::{Value, json};
use std::{collections::HashSet, path::PathBuf};

#[derive(Serialize, Deserialize, Clone)]
#[serde(deny_unknown_fields)]
pub(super) struct ImportRequest {
    pub(super) request: String,
    pub(super) fingerprint: String,
    pub(super) directory: PathBuf,
    pub(super) name: String,
    selected: Vec<usize>,
}

pub(super) fn real_paths(torrent: &Torrent) -> Vec<Vec<String>> {
    torrent
        .files()
        .iter()
        .filter(|f| !f.padding)
        .map(|f| f.path.clone())
        .collect()
}

/// 输入编号始终是原始元数据里的位置，不能把填充文件当作可勾选的实体。
pub(super) fn selection_flags(meta: &Torrent, ids: &[usize]) -> Result<Vec<bool>, Error> {
    let mut selected: HashSet<_> = ids.iter().copied().collect();
    if selected.is_empty() || selected.len() != ids.len() {
        return Err(Error::InvalidInput);
    }
    let flags = meta
        .files()
        .iter()
        .enumerate()
        .filter(|(_, f)| !f.padding)
        .map(|(i, _)| selected.remove(&i))
        .collect();
    if !selected.is_empty() {
        return Err(Error::InvalidInput);
    }
    Ok(flags)
}

impl Service {
    pub(in crate::api) async fn preview(&self, body: &[u8]) -> Result<Value, Error> {
        #[derive(Deserialize)]
        #[serde(deny_unknown_fields)]
        struct Request {
            torrent_path: PathBuf,
        }
        let mut slot = self.preview.lock().await;
        let meta = sources::preview_torrent(decode::<Request>(body)?.torrent_path).await?;
        let mut list = Self::file_list(&meta, None)?;
        list["fingerprint"] = json!(meta.preview_fingerprint());
        *slot = Some(meta);
        Ok(list)
    }

    pub(super) async fn attach_import(
        &self,
        r: ImportRequest,
        existing: Option<TaskId>,
        paused: bool,
        announce: Option<bool>,
        input: Option<download_kernel::controller::TaskInput>,
        replace: Option<TaskId>,
    ) -> Result<TaskId, Error> {
        let m = self.kernel.management();
        let mut created = None;
        let (torrent, paths) = if let Some(id) = existing {
            (
                m.restore_import(id, r.request.clone()).await?,
                m.bt_outputs(id).await?.outputs,
            )
        } else {
            let mut meta = {
                let mut preview = self.preview.lock().await;
                if preview.as_ref().and_then(Torrent::preview_fingerprint) != Some(&r.fingerprint) {
                    return Err(Error::Conflict);
                }
                preview.take().ok_or(Error::Missing)?
            };
            meta.confirm_preview(r.request.clone())?;
            let flags = selection_flags(&meta, &r.selected)?;
            let mut allocation =
                outputs::torrent(m.clone(), r.directory, real_paths(&meta), r.name, flags).await?;
            let paths = std::mem::take(&mut allocation.outputs);
            created = Some(allocation);
            (meta, paths)
        };
        let result = async {
            let cfg = if torrent.is_private() {
                &self.sources.private
            } else {
                &self.sources.public
            }
            .clone()
            .ok_or(Error::Unsupported)?;
            let entries = sources::entries(&torrent, paths.clone())?;
            let source = BtSource::Torrent { torrent, entries };
            // 文件选择、路径分配与本机权限都通过后，才允许停止旧任务。
            if let Some(old) = replace {
                self.retire_bt(old).await?;
            }
            let driver = match existing {
                Some(id) => {
                    self.kernel
                        .restore_bt_with_announce(id, source, cfg, announce)
                        .await
                }
                None => {
                    self.kernel
                        .add_bt_with_input(
                            source,
                            cfg,
                            paused,
                            announce.unwrap_or(true),
                            input.ok_or(Error::InvalidInput)?,
                        )
                        .await
                }
            }
            .map_err(bt_error)?;
            if let Some(allocation) = &mut created {
                m.register_bt_directories(driver.id(), std::mem::take(&mut allocation.created))
                    .await?;
            }
            Ok(driver.id())
        }
        .await;
        // 驱动启动可能在任务提交后失败。只有能够确认尚未建档才可清空本次创建的空目录。
        if result.is_err()
            && let Some(allocation) = created
            && matches!(m.find_import(r.request).await, Ok(None))
        {
            allocation.rollback().await;
        }
        result
    }

    pub(super) async fn cached_torrent(&self, magnet: &Magnet) -> Result<Torrent, Error> {
        let bytes = self
            .kernel
            .management()
            .cached_metadata(magnet)
            .await?
            .ok_or(Error::Missing)?;
        let torrent = tokio::task::spawn_blocking(move || Torrent::parse(&bytes))
            .await
            .map_err(|_| Error::Closed)?
            .map_err(bt_error)?;
        magnet.verify(&torrent).map_err(bt_error)?;
        if torrent.is_private() || !torrent.trackers().is_empty() {
            return Err(Error::Blocked);
        }
        Ok(torrent)
    }

    /// 绑定结果丢失时返回原路径。查无元数据时不分配、不联网，也不改变暂停意图。
    pub(in crate::api) async fn layout(&self, body: &[u8]) -> Result<Value, Error> {
        #[derive(Deserialize)]
        #[serde(deny_unknown_fields)]
        struct Request {
            task_id: TaskId,
            uri: String,
            directory: PathBuf,
        }
        let r: Request = decode(body)?;
        self.bind_layout(r.task_id, r.uri, r.directory, true).await
    }

    pub(super) async fn bind_layout(
        &self,
        id: TaskId,
        uri: String,
        directory: PathBuf,
        immediate: bool,
    ) -> Result<Value, Error> {
        let magnet = Magnet::parse(&uri).map_err(bt_error)?;
        let m = self.kernel.management();
        if m.find_magnet(&magnet, &directory).await.map_err(bt_error)? != Some(id) {
            return Err(Error::Conflict);
        }
        if m.snapshot(id).await?.task.selected_size.is_some() {
            let meta = self.cached_torrent(&magnet).await?;
            let outputs = self
                .kernel
                .bound_magnet_outputs(id, &magnet, &directory, &meta)
                .await
                .map_err(bt_error)?;
            let layout = m.bt_outputs(id).await?;
            if outputs != layout.outputs {
                return Err(Error::Stale);
            }
            let mut data = Self::file_list(&meta, Some(&layout.outputs))?;
            data["layout_revision"] = json!(layout.layout_revision);
            return Ok(data);
        }
        let task = self
            .magnets
            .lock()
            .await
            .get(&id)
            .cloned()
            .ok_or(Error::Missing)?;
        let mut jobs = self.layouts.lock().await;
        if jobs.get(&id).is_some_and(|job| !job.is_finished()) {
            return Ok(Value::Null);
        }
        if let Some(job) = jobs.remove(&id) {
            // 上一次失败已通过状态上报，用户本次继续应真正重试。
            let _ = job.await.map_err(|_| Error::Closed)?;
        }
        jobs.retain(|_, job| !job.is_finished());
        if immediate && task.metainfo().is_some() {
            drop(jobs);
            let meta = prepare_files(&m, &task, magnet, directory).await?;
            self.magnets.lock().await.remove(&id);
            let layout = m.bt_outputs(id).await?;
            let mut data = Self::file_list(&meta, Some(&layout.outputs))?;
            data["layout_revision"] = json!(layout.layout_revision);
            return Ok(data);
        }

        // 在授权目录后订阅驱动事件。即使宿主不再请求列表，收到元数据也能开始下载。
        let adding = self.adding.clone();
        let magnets = self.magnets.clone();
        let unavailable = self.unavailable.clone();
        let changes = self.changes.clone();
        jobs.insert(
            id,
            tokio::spawn(async move {
                let mut task = task;
                let state = task
                    .wait_for(|state| {
                        matches!(
                            state,
                            BtState::AwaitingLayout
                                | BtState::Removed
                                | BtState::Closed
                                | BtState::Failed(_)
                        )
                    })
                    .await?;
                if state != BtState::AwaitingLayout {
                    return Ok(());
                }
                let _guard = adding.lock().await;
                let result = prepare_files(&m, &task, magnet, directory).await;
                if let Err(error) = result {
                    if error != Error::Missing {
                        tracing::warn!(?id, ?error, "磁链文件准备失败");
                        unavailable.lock().await.insert(id);
                        changes.lock().await.notify(id);
                    }
                    return Ok(());
                }
                unavailable.lock().await.remove(&id);
                magnets.lock().await.remove(&id);
                Ok(())
            }),
        );
        Ok(Value::Null)
    }
}

async fn prepare_files(
    m: &Management,
    task: &BtTask,
    magnet: Magnet,
    directory: PathBuf,
) -> Result<Torrent, Error> {
    let id = task.id();
    let view = m.snapshot(id).await?;
    if view.task.deleting || view.recovery_blocked || view.task.selected_size.is_some() {
        return Err(Error::Conflict);
    }
    // 先确认交换内容已成功持久化。主机没有归档副本，不能在缓存写入失败后提交不可恢复的布局。
    let bytes = task.metainfo().ok_or(Error::Busy)?;
    let cached = m.cached_metadata(&magnet).await?.ok_or(Error::Storage)?;
    if cached != bytes {
        return Err(Error::InvalidStore);
    }
    let meta = tokio::task::spawn_blocking(move || Torrent::parse(&bytes))
        .await
        .map_err(|_| Error::Closed)?
        .map_err(bt_error)?;
    let selected = magnet.selection(&meta).map_err(bt_error)?;
    let flags = meta
        .files()
        .iter()
        .zip(selected)
        .filter(|(f, _)| !f.padding)
        .map(|(_, s)| s)
        .collect();
    let fallback = format!("BT-{}", id.sequence());
    let name = magnet.display_name().unwrap_or(&fallback).to_owned();
    let mut allocation =
        outputs::torrent(m.clone(), directory, real_paths(&meta), name, flags).await?;
    let paths = std::mem::take(&mut allocation.outputs);
    let result = async {
        let entries = sources::entries(&meta, paths)?;
        task.bind_files(entries).await.map_err(bt_error)
    }
    .await;
    if let Err(error) = result {
        let snapshot = m.snapshot(id).await;
        if matches!(snapshot, Err(Error::Missing))
            || snapshot.is_ok_and(|s| s.task.selected_size.is_none())
        {
            allocation.rollback().await;
        }
        return Err(error);
    }
    m.register_bt_directories(id, allocation.created).await?;
    Ok(meta)
}
