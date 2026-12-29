//! 磁力任务和文件下载共用同一任务实例。只有完整的种子身份与授权布局都通过才能创建文件。
mod fetch;
mod shared;
pub(crate) use shared::MetadataPool;
mod layers;
mod uri;

use super::{BtError, Result, Task, Torrent};
use crate::{
    EngineHandle, Error, Protocol, TaskId, TaskKey,
    controller::{Command, Outcome},
    storage::Entry,
};
use std::{net::SocketAddr, ops::RangeInclusive, path::Path, sync::Arc};
use tokio::sync::Semaphore;
use url::Url;

/// 磁力声明及待筛选的来源。运行期身份只使用规范化地址摘要。
#[derive(Clone)]
pub struct Magnet {
    source: [u8; 32], // 规范化 URI 的摘要，包括来源及选文件参数
    identity: super::InfoHash,
    name: Option<String>,                 // 显示提示，不参与路径选择
    trackers: Vec<Url>,                   // 尚未授权的 Tracker
    peers: Vec<SocketAddr>,               // 尚未授权的直接对端
    selected: Vec<RangeInclusive<usize>>, // 确认布局后再展开
}

/// 解析期任务。可用同一编号暂停、恢复和删除，绑定文件后原有控制意图继续生效。
#[derive(Clone)]
pub struct MagnetTask {
    pub(super) h: EngineHandle, // 所属引擎
    id: TaskId,                 // 控制器实例号
    key: TaskKey,               // 用于防止旧请求绑定到重加后的任务
    magnet: Arc<Magnet>,        // 尚未证实的来源提示
}

/// 经过完整校验的种子。保存 metainfo 后可在重启时直接调用 Torrent::parse 重新绑定。
pub struct Metadata {
    pub(crate) handoff: Vec<Box<super::Handoff>>,
    bytes: Arc<[u8]>, // 最小种子，只含原始 info 和必要的片层
    torrent: Torrent, // 已通过本地种子入口的全部检查
}

impl Metadata {
    #[cfg(test)]
    pub(crate) fn parse(bytes: Arc<[u8]>) -> Result<Self> {
        let torrent = Torrent::parse(&bytes)?;
        Ok(Self {
            bytes,
            torrent,
            handoff: vec![],
        })
    }
    pub(crate) fn selected(bytes: Arc<[u8]>, identity: super::InfoHash) -> Result<Self> {
        let torrent = Torrent::selected(&bytes, identity)?;
        Ok(Self {
            bytes,
            torrent,
            handoff: vec![],
        })
    }

    pub(crate) fn shared_bytes(&self) -> Arc<[u8]> {
        self.bytes.clone()
    }

    /// 最小种子的原始编码，借用期随当前对象结束。外部来源提示不写入此编码。
    pub fn metainfo(&self) -> &[u8] {
        &self.bytes
    }
    /// 读取校验后的布局，供调用方选择文件和授权路径。
    pub(crate) fn piece_count(&self) -> usize {
        self.torrent().hashes.len()
    }
    pub fn torrent(&self) -> &Torrent {
        &self.torrent
    }
    /// 转移种子所有权，释放封装字节，可交给 MagnetTask::bind。
    pub fn into_torrent(self) -> Torrent {
        self.torrent
    }
}

#[derive(Clone)]
pub(crate) struct Budget(pub(super) Arc<Semaphore>);
impl Default for Budget {
    fn default() -> Self {
        Self(Arc::new(Semaphore::new(2 * super::bencode::MAX_BYTES)))
    }
}

impl Magnet {
    /// 在持久化引擎中按规范化地址和绝对目标目录建档。首次暂停意图由 paused 指定。
    /// 不创建输出文件。相同作用域重复添加返回原实例，路径无效或内核拒绝时返回错误。
    pub async fn add(self, h: &EngineHandle, directory: &Path, paused: bool) -> Result<MagnetTask> {
        self.attach(h, directory, paused, None, None).await
    }

    pub(crate) fn key(&self, directory: &Path) -> Result<TaskKey> {
        if !directory.is_absolute() {
            return Err(BtError::Layout);
        }
        Ok(TaskKey {
            protocol: Protocol::Bt,
            fingerprint: format!("magnet:{}", hex::encode(self.source)),
            destination: directory.to_str().ok_or(BtError::Layout)?.to_owned(),
        })
    }

    pub(crate) async fn attach(
        self,
        h: &EngineHandle,
        directory: &Path,
        paused: bool,
        existing: Option<TaskId>,
        input: Option<crate::controller::TaskInput>,
    ) -> Result<MagnetTask> {
        let key = self.key(directory)?;
        let id = if let Some(id) = existing {
            h.check_p2p_source(id, key.clone(), None).await?;
            id
        } else {
            let op = h
                .management()
                .submit_with_input(
                    Command::PrepareMagnet {
                        key: key.clone(),
                        paused,
                    },
                    None,
                    input,
                )
                .await?;
            let Outcome::Added(id) = op.wait().await? else {
                return Err(Error::InvalidStore.into());
            };
            id
        };
        let mut owner = h.for_task(id);
        if h.network().task_scoped() {
            // 按字节限制同一任务的原始 info 缓冲，总量相当于两份最大元数据。
            owner.bt.metadata = Budget::default();
        }
        Ok(MagnetTask {
            h: owner,
            id,
            key,
            magnet: Arc::new(self),
        })
    }
}

impl MagnetTask {
    /// 调度及查询使用的实例编号。解析成功不会重建任务。
    pub fn id(&self) -> TaskId {
        self.id
    }
    /// 原始磁力声明，只读借用，来源提示未经网络授权。
    pub fn magnet(&self) -> &Magnet {
        &self.magnet
    }

    /// 按 Torrent::files 顺序显式绑定本地授权。重启后再次传入相同种子和布局。
    /// 标识冲突、任务已移除或试图更改原有文件映射时拒绝。只接受已验证的完整种子。
    pub async fn bind(&self, mut torrent: Torrent, entries: Vec<Entry>) -> Result<Task> {
        self.magnet.verify(&torrent)?;
        if !torrent.is_private() && torrent.trackers.is_empty() {
            torrent.trackers = self
                .magnet
                .trackers()
                .iter()
                .cloned()
                .map(|url| vec![url])
                .collect();
        }
        torrent
            .install(
                &self.h,
                entries,
                super::pieces::Install::Magnet(self.id, self.key.clone()),
            )
            .await
    }
}
