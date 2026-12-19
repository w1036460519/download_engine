//! 正文按资源窗口写盘。只有完整且持久化的强验证器分段才可成为下一次续传的起点。
use super::{ChannelLease, Client, HttpError, Lease, Result, Transfer, Wire, wire::Body};
use crate::storage::Unit;
use sha2::{Digest, Sha256};

impl Client {
    pub(super) async fn copy(
        &self,
        job: &Transfer<'_>,
        channel: &ChannelLease,
        wire: &mut Wire,
        mut body: Body,
    ) -> Result<Lease> {
        let h = job.h;
        let lease = channel.bind(h.download_ready(job.id).await?)?;
        super::exchange::wait_enabled(&h.bandwidth(), &lease.run).await?;
        let mut offset = body.offset;
        // 200 响应无条件从零开始。先提交旧断点作废事务，再允许存储层截断原内容。
        h.prepare_http(&lease, offset, body.total).await?;
        let block = self.config.block_size.get();
        loop {
            let amount = body
                .total
                .map_or(block as u64, |total| (total - offset).min(block as u64));
            if amount == 0 {
                if wire.available(&mut body.framing).await? != 0 {
                    return Err(HttpError::Range);
                }
                break;
            }
            let end = offset.checked_add(amount).ok_or(HttpError::Range)?;
            let mut request = job.reserve(Some(&lease), offset..end).await?;
            let buf = wire.fill(&mut body.framing, &mut request).await?;
            if !request.remaining().is_empty() {
                if body.total.is_some() {
                    return Err(HttpError::Incomplete);
                }
                if !buf.is_empty() {
                    h.write_tail(request, buf).await?;
                }
                break;
            }
            let proof = body
                .evidence
                .as_ref()
                .filter(|_| body.total.is_some_and(|n| end < n))
                .map(|evidence| Unit {
                    range: offset..end,
                    sha256: Sha256::digest(&buf).into(),
                    evidence: evidence.clone(),
                });
            h.write(request, buf).await?;
            if let Some(unit) = proof {
                h.verify_unit(&lease, unit).await?;
            }
            offset = end;
        }
        // 末块必须等待整个响应正常收尾，并由 complete 原子提交完成状态。
        Ok(lease)
    }
}
