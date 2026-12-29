//! 只有已验证的种子可提交交换数据。读取任务来源需同时匹配请求摘要和不可复用的实例号。
use super::{EngineHandle, Management, Message};
use crate::{
    Error, TaskId,
    bt::{
        Magnet, Torrent,
        catalog::{Exchange, valid_digest},
    },
};
use std::sync::Arc;

/// 一次从同一份已提交清单读取输出和版本，避免在两次请求间发生改选。
#[derive(serde::Serialize)]
pub struct BtOutputs {
    pub task_id: TaskId,
    pub layout_revision: super::OperationId,
    pub outputs: Vec<Option<std::path::PathBuf>>,
    /// 与 outputs 一一对应。未选为 None；已选按实际文件内已校验的字节数统计。
    /// 进度由详情接口单独公开，添加回执和布局查询只包含稳定字段。
    #[serde(skip)]
    pub verified_bytes: Vec<Option<u64>>,
    /// 仅详情查询返回原始种子编号与长度。
    #[serde(skip)]
    pub file_ids: Vec<usize>,
    #[serde(skip)]
    pub lengths: Vec<u64>,
}

impl BtOutputs {
    pub(super) fn snapshot(
        engine: &crate::Engine,
        id: TaskId,
        detail: bool,
    ) -> Result<Self, Error> {
        use crate::storage::{Entry, Layout};

        let (disk, verified) = engine.bt_manifest(id)?;
        let manifest = &disk.manifest;
        let Layout::Torrent { entries, .. } = &manifest.layout else {
            return Err(Error::Conflict);
        };
        let mut file_ids = Vec::new();
        let mut lengths = Vec::new();
        let mut outputs = Vec::with_capacity(entries.len());
        let mut verified_bytes = Vec::with_capacity(entries.len());
        for (index, entry) in entries.iter().enumerate() {
            let (path, length) = match entry {
                Entry::Padding(_) => continue,
                Entry::Selected {
                    path,
                    length,
                    share: true,
                } => (Some(path), *length),
                Entry::Skip(length) => (None, *length),
                _ => return Err(Error::Unsupported),
            };
            if detail {
                file_ids.push(if disk.explicit_padding() {
                    index
                } else {
                    file_ids.len()
                });
                lengths.push(length);
            }
            outputs.push(path.cloned());
            verified_bytes.push(path.map(|_| verified.get(index).copied().unwrap_or(0)));
        }
        Ok(Self {
            task_id: id,
            layout_revision: manifest.layout_revision().ok_or(Error::Conflict)?,
            outputs,
            verified_bytes,
            file_ids,
            lengths,
        })
    }
}

impl EngineHandle {
    pub(crate) async fn cached_metadata(
        &self,
        magnet: &Magnet,
    ) -> Result<Option<Arc<[u8]>>, Error> {
        self.management.cached_metadata(magnet).await
    }

    pub(crate) async fn remember_metadata(
        &self,
        id: TaskId,
        identity: crate::bt::InfoHash,
        bytes: Arc<[u8]>,
    ) -> Result<(), Error> {
        self.management.remember_metadata(id, identity, bytes).await
    }
}

impl Management {
    /// 从指定文件偏移开始的连续可读长度。HTTP 仅返回已写区间，BT 和 ED2K 仅返回已校验区间。
    pub async fn media_available(
        &self,
        id: TaskId,
        path: Arc<std::path::PathBuf>,
        offset: u64,
    ) -> Result<u64, Error> {
        self.call(|tx| Message::MediaAvailable(id, path, offset, tx))
            .await
    }

    /// 只返回最小交换内容，不携带其他任务的 Tracker。调用者仍须核对所有声明及私有标识。
    pub async fn cached_metadata(&self, magnet: &Magnet) -> Result<Option<Arc<[u8]>>, Error> {
        let hashes = magnet.identity();
        self.call(|tx| Message::CachedMetadata(hashes, tx)).await
    }

    pub(crate) async fn remember_metadata(
        &self,
        id: TaskId,
        identity: crate::bt::InfoHash,
        bytes: Arc<[u8]>,
    ) -> Result<(), Error> {
        self.call(|tx| Message::RememberMetadata(id, identity, bytes, tx))
            .await
    }

    /// 只返回已确认的真实文件布局，未选文件保留空位，填充和内部空隙不占编号。
    pub async fn bt_outputs(&self, id: TaskId) -> Result<BtOutputs, Error> {
        self.call(|tx| Message::BtOutputs(id, false, tx)).await
    }

    pub async fn bt_file_details(&self, id: TaskId) -> Result<BtOutputs, Error> {
        self.call(|tx| Message::BtOutputs(id, true, tx)).await
    }

    /// 只登记本次由管理层独占创建的目录，按创建顺序提供。旧布局或用户指定的已有目录不得登记。
    pub async fn register_bt_directories(
        &self,
        id: TaskId,
        paths: Vec<std::path::PathBuf>,
    ) -> Result<(), Error> {
        if paths.is_empty() {
            return Ok(());
        }
        self.call(|tx| Message::RegisterDirectories(id, paths, tx))
            .await
    }

    pub async fn find_import(&self, request: String) -> Result<Option<TaskId>, Error> {
        if !valid_digest(&request) {
            return Err(Error::InvalidInput);
        }
        self.call(|tx| Message::FindImport(request, tx)).await
    }

    /// 用完整身份查找已建档任务，包括尚未取得元数据的磁链。
    pub async fn find_bt_hash(
        &self,
        identity: crate::bt::InfoHash,
    ) -> Result<Option<TaskId>, Error> {
        self.call(|tx| Message::FindBtHash(identity, tx)).await
    }

    pub async fn restore_import(&self, id: TaskId, request: String) -> Result<Torrent, Error> {
        if !valid_digest(&request) {
            return Err(Error::InvalidInput);
        }
        let (exchange, trackers): (Exchange, Vec<u8>) = self
            .call(|tx| Message::RestoreImport(id, request, tx))
            .await?;
        tokio::task::spawn_blocking(move || Torrent::from_catalog(exchange, &trackers))
            .await
            .map_err(|_| Error::Closed)?
    }
}
