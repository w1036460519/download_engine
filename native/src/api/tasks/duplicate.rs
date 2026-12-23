//! 任务号标识一次建档。BT 内容以完整 infohash 判重，不能用带目录的来源摘要代替。
use super::{Error, Magnet, Protocol, Record, Service, Source, TaskContext, TaskId, bt_error};
use download_kernel::controller::Command;
use std::path::Path;

#[derive(Clone, Copy)]
struct Hashes {
    v1: Option<[u8; 20]>,
    v2: Option<[u8; 32]>,
}

impl Hashes {
    fn magnet(magnet: &Magnet) -> Self {
        Self {
            v1: magnet.info_hash_v1(),
            v2: magnet.info_hash_v2(),
        }
    }

    // 未解析磁链可能只声明一种版本。两个版本都声明了却互相矛盾时禁止覆盖。
    fn matches(self, other: Self) -> Result<bool, Error> {
        let v1 = self.v1.zip(other.v1).map(|(a, b)| a == b);
        let v2 = self.v2.zip(other.v2).map(|(a, b)| a == b);
        match (v1, v2) {
            (Some(true), Some(false)) | (Some(false), Some(true)) => Err(Error::Conflict),
            (Some(true), _) | (_, Some(true)) => Ok(true),
            _ => Ok(false),
        }
    }
}

impl TaskContext {
    pub(super) fn directory(&self) -> Option<&Path> {
        match self {
            Source::PublicMagnet { directory, .. } => Some(directory),
            Source::ImportedTorrent(request) => Some(&request.directory),
            _ => None,
        }
    }
}

impl Service {
    pub(super) async fn saved_context(&self, id: TaskId) -> Result<TaskContext, Error> {
        let bytes = self
            .kernel
            .management()
            .task_input(id)
            .await?
            .ok_or(Error::InvalidStore)?;
        let record: Record = serde_json::from_slice(&bytes).map_err(|_| Error::InvalidStore)?;
        TaskContext::from_source(record.source)
    }

    pub(super) async fn same_bt_resource(
        &self,
        source: &TaskContext,
    ) -> Result<Option<(TaskId, TaskContext)>, Error> {
        let hashes = match source {
            Source::PublicMagnet { uri, .. } => Hashes::magnet(&uri.parsed),
            Source::ImportedTorrent(r) => {
                let preview = self.preview.lock().await;
                let torrent = preview
                    .as_ref()
                    .filter(|t| t.preview_fingerprint() == Some(&r.fingerprint))
                    .ok_or(Error::Conflict)?;
                Hashes {
                    v1: torrent.info_hash_v1(),
                    v2: torrent.info_hash_v2(),
                }
            }
            _ => return Ok(None),
        };
        let m = self.kernel.management();
        let mut existing = None;
        if let Some(id) = m.find_bt_hash(hashes.v1, hashes.v2).await? {
            let previous = self.saved_context(id).await?;
            if previous.directory().is_none() {
                return Err(Error::InvalidStore);
            }
            existing = Some((id, previous));
        }
        let bound = existing.is_some();

        // 未绑定磁链尚未关联 task_metadata。只读取本机这些任务的来源，不加载所有种子。
        for (id, view) in m.list().await? {
            if view.task.protocol != Protocol::Bt || view.task.selected_size.is_some() {
                continue;
            }
            let Some(input) = m.task_input(id).await? else {
                continue;
            };
            let record: Record = serde_json::from_slice(&input).map_err(|_| Error::InvalidStore)?;
            let previous = TaskContext::from_source(record.source)?;
            let Source::PublicMagnet { uri, .. } = &previous else {
                continue;
            };
            if !hashes.matches(Hashes::magnet(&uri.parsed))? {
                continue;
            }
            if existing.is_some() {
                return Err(Error::Conflict);
            }
            existing = Some((id, previous));
        }
        if let Some((id, previous)) = &existing {
            // 查到的本机输入必须能按原始授权查回同一任务，禁止凭一条损坏的记录替换其他任务。
            if previous.find(&m).await? != Some(*id) {
                return Err(Error::Conflict);
            }
            if let Source::PublicMagnet { uri, .. } = source {
                // 磁链收到元数据但尚未绑定时，缓存同样可以提前拒绝私有种子或越界选择。
                match self.cached_torrent(&uri.parsed).await {
                    Ok(meta) => {
                        uri.parsed.selection(&meta).map_err(bt_error)?;
                    }
                    Err(Error::Missing) if !bound => {}
                    Err(error) => return Err(error),
                }
            }
        }
        Ok(existing)
    }

    pub(super) async fn retire_bt(&self, id: TaskId) -> Result<(), Error> {
        let m = self.kernel.management();
        if m.snapshot(id).await?.task.deleting {
            return Err(Error::Deleting);
        }
        // 提交后等待旧驱动排空，防止两个实例并发写入相同的内部整片文件。
        m.submit(Command::ReplaceBt(id)).await?.wait().await?;
        self.forget_task(id).await;
        Ok(())
    }
}

#[cfg(test)]
mod tests;
