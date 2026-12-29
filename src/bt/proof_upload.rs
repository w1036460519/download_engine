//! 哈希请求独立于对端的 choke 状态。使用上传授权和磁盘窗口按需构造叶层，单连接串行处理。
use super::{
    BtError, Config, Result, Task,
    file_tree::Span,
    merkle::{Hash, Layers, Leaves},
    proof::Query,
};
use crate::{
    Error,
    network::{ChannelLease, direct::Writer},
};
use tokio::{sync::mpsc, time::Instant};

pub(super) struct Job {
    pub gate: super::session::Gate,
    pub query: Query,          // 完整保留对端的五个字段，拒绝时也须原样返回
    pub channel: ChannelLease, // 不得借用下载方向读取文件
}

impl Job {
    // 同一文件根可对应多份本地文件。只从有完整对外授权的副本读取。
    fn source<'a>(&self, task: &'a Task) -> Option<(&'a Span, u32, u32)> {
        let q = self.query;
        for file in task.torrent().file_tree()?.candidates(&q.root) {
            let tree = &file.tree;
            if !q.valid(tree) {
                return None;
            }
            let shift = tree.base - q.base;
            let start = q.index >> shift;
            let end = (u64::from(q.index) + u64::from(q.count)).div_ceil(1 << shift) as u32;
            let actual = tree.length.div_ceil(u64::from(task.torrent().size)) as u32;
            if start < actual
                && (start..end.min(actual)).all(|piece| task.shareable(file.start + piece))
            {
                return Some((file, start, end));
            }
        }
        None
    }

    async fn read_piece(
        &self,
        task: &Task,
        config: Config,
        piece: u32,
        deadline: Instant,
    ) -> Result<Leaves> {
        let span = task.torrent().span(piece)?;
        let h = &task.h;
        let lease = self
            .channel
            .bind(h.upload_ready(task.id, span.clone()).await?)?;
        let mut leaves = Leaves::default();
        let mut start = span.start;
        while start < span.end {
            let end = span
                .end
                .min(start + h.max_request_bytes().min(64 * 1024) as u64);
            let request = lease.reserve(config.disk, start..end, deadline).await?;
            h.read_upload(request).await?.hash_bt(&mut leaves)?;
            start = end;
        }
        Ok(leaves)
    }

    async fn answer(
        &self,
        task: &Task,
        config: Config,
        deadline: Instant,
    ) -> Result<Option<Vec<Hash>>> {
        let Some((file, start, end)) = self.source(task) else {
            return Ok(None);
        };
        let q = self.query;
        let tree = &file.tree;
        let mut hashes = Vec::with_capacity(q.response_len());
        for piece in start..end {
            let root = tree.node(tree.base, piece)?;
            if q.base == tree.base {
                hashes.push(root);
            } else if u64::from(piece) * u64::from(task.torrent().size) >= tree.length {
                hashes.resize(hashes.len() + (1 << tree.base), [0; 32]);
            } else {
                // 一个大片需要多组证明。任务内只缓存最近一片，避免每 512 个叶子重新读取整片。
                // 每次仍要用上面的 source 复查片状态和分享授权，缓存中只存通过片根校验的摘要。
                let mut cache = task.proof_cache().await;
                let height = tree.base;
                if !cache
                    .as_ref()
                    .is_some_and(|layers| layers.root == root && layers.height == height)
                {
                    let leaves = self
                        .read_piece(task, config, file.start + piece, deadline)
                        .await?;
                    *cache = Some(
                        tokio::task::spawn_blocking(move || {
                            Layers::verified(leaves.finish(height)?, root)
                        })
                        .await
                        .map_err(|_| Error::Storage)?
                        .ok_or(BtError::Proof)?,
                    );
                }
                let levels = cache.as_ref().ok_or(BtError::Proof)?;
                let width = 1 << height;
                let offset = q.index % width;
                for i in offset..offset + q.count.min(width) {
                    hashes.push(levels.node(0, i).ok_or(BtError::Proof)?);
                }
                for level in q.count.ilog2()..height.min(q.end_level()) {
                    hashes.push(
                        levels
                            .node(level, (offset >> level) ^ 1)
                            .ok_or(BtError::Proof)?,
                    );
                }
            }
        }
        // 片根之上的兄弟节点来自已认证片层，不读取相邻文件或未选片的内容。
        let first = (q.base + q.count.ilog2()).max(tree.base);
        for level in first..q.end_level() {
            let sibling = (q.index >> (level - q.base)) ^ 1;
            hashes.push(tree.node(level, sibling)?);
        }
        if hashes.len() != q.response_len() {
            return Err(BtError::Proof);
        }
        Ok(Some(hashes))
    }
}

pub(super) async fn serve(
    task: &Task,
    source: crate::network::Source,
    config: Config,
    mut rx: mpsc::Receiver<Job>,
    writer: Writer,
    clock: &super::session::Clock,
) -> Result<()> {
    while let Some(job) = rx.recv().await {
        if job.gate.changed() || job.gate.paused() {
            continue;
        }
        let mut gate = job.gate.clone();
        let deadline = clock.deadline(config.idle_timeout);
        let response = tokio::select! {
            biased;
            _ = gate.next()=>continue,
            _ = job.channel.cancelled() => None,
            result = job.answer(task, config, deadline) => match result {
                Ok(nodes) => nodes,
                Err(BtError::Cancelled | BtError::Kernel(Error::SharingStopped | Error::Blocked | Error::Busy | Error::Paused | Error::Stale)) => None,
                Err(err) => return Err(err),
            }
        };
        let data = match response {
            Some(hashes)
                if !job.channel.is_cancelled()
                    && !task.blocked(source, crate::Direction::Upload) =>
            {
                job.query.frame(22, &hashes)
            }
            _ => job.query.frame(23, &[]),
        };
        // 等待写锁期间暂停或撤权时，不得将旧请求的证明发送到恢复后的会话。
        let cancel = tokio_util::sync::CancellationToken::new();
        writer
            .optional_control(
                &data,
                &cancel,
                async {
                    let _ = gate.next().await;
                },
                || !job.gate.changed() && !job.channel.is_cancelled(),
            )
            .await?;
    }
    Ok(())
}
