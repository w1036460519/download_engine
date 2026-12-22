//! 宿主丢失添加回执时，只按原始创建参数查询。复用各协议的判重规则，
//! 不重放创建、不授予来源、不改暂停状态，也不按文件名猜测任务归属。
use super::{Management, Message};
use crate::{
    Error, TaskId, TaskKey,
    bt::{BtError, Magnet, Torrent},
    ed2k::Link,
    http::{self, HttpError},
    storage::{Entry, Layout},
};
use std::path::{Path, PathBuf};

impl Management {
    async fn find_added(
        &self,
        key: TaskKey,
        layout: Option<Layout>,
    ) -> Result<Option<TaskId>, Error> {
        self.call(|reply| Message::FindAdded(key, layout, reply))
            .await
    }

    /// 使用请求路径核对身份，实际重名路径仍从 http_output 读取。
    pub async fn find_http(&self, url: &str, output: PathBuf) -> Result<Option<TaskId>, HttpError> {
        if !output.is_absolute() || output.file_name().is_none() {
            return Err(Error::InvalidInput.into());
        }
        // 宿主提交规范父目录，直接在单写者队列核对。已移走的卷不影响回执查询。
        let (_, key) = http::creation_key(url, &output)?;
        if let Some(id) = self
            .find_added(key, Some(Layout::Stream(output.clone())))
            .await?
        {
            return Ok(Some(id));
        }
        // 其他调用方可能使用父目录别名，仅在未命中时尝试规范化。
        let Some(canonical) = crate::storage::lookup_output_alias(output.clone()).await? else {
            return Ok(None);
        };
        if output == canonical {
            return Ok(None);
        }
        let output = canonical;
        let (_, key) = http::creation_key(url, &output)?;
        Ok(self.find_added(key, Some(Layout::Stream(output))).await?)
    }

    /// 返回实际登记的绝对路径，含首次建档时产生的重名编号。
    pub async fn ed2k_output(&self, id: TaskId) -> Result<PathBuf, Error> {
        self.call(|tx| Message::SingleOutput(id, crate::Protocol::Ed2k, tx))
            .await
    }

    /// 只按完整原始链接与请求路径查回执，不能按文件哈希合并不同来源。
    pub async fn find_ed2k(&self, link: &Link, output: PathBuf) -> Result<Option<TaskId>, Error> {
        let (key, layout) = link.creation_layout(output)?;
        self.find_added(key, Some(layout)).await
    }

    pub async fn find_magnet(
        &self,
        magnet: &Magnet,
        directory: &Path,
    ) -> Result<Option<TaskId>, BtError> {
        Ok(self.find_added(magnet.key(directory)?, None).await?)
    }

    /// 核对初次添加时的完整输出映射，包括未选文件和填充位置。
    pub async fn find_torrent(
        &self,
        torrent: &Torrent,
        entries: Vec<Entry>,
    ) -> Result<Option<TaskId>, BtError> {
        let (key, layout) = torrent.creation_layout(entries)?;
        Ok(self.find_added(key, Some(layout)).await?)
    }
}
