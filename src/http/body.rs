//! 同一片中，读网络、写文件、按阈值同步严格串行。各片之间只共享任务的文件写锁。
use super::{
    ChannelLease, Client, HttpError, HttpLayout, Lease, Result, Transfer, Wire,
    piece::SYNC_BYTES,
    wire::{Body, Framing},
};

/// 一个响应的数据边界。探测响应只占第一片的前缀，其余区间一片对应一个响应。
pub(super) struct Span {
    pub index: usize,
    pub start: u64,
    pub end: Option<u64>,
    pub resumable: bool,
}

impl Client {
    /// 接收完整响应。服务器忽略 Range 或更换资源时复用已经拿到的 200 正文。
    pub(super) async fn copy(
        &self,
        job: &Transfer<'_>,
        channel: &ChannelLease,
        wire: &mut Wire,
        body: Body,
    ) -> Result<Lease> {
        let lease = channel.bind(job.lease().await?)?;
        super::exchange::wait_enabled(&job.h.bandwidth(), &lease.run).await?;
        let layout = match (body.total, body.evidence) {
            (Some(total), Some(evidence)) if total > 0 => Some(HttpLayout::new(total, 1, evidence)),
            _ => None,
        };
        crate::diagnostics::http(
            job.id,
            "full",
            false,
            format_args!("total={:?} resumable={}", body.total, layout.is_some()),
        );
        let span = Span {
            index: 0,
            start: 0,
            end: body.total,
            resumable: layout.is_some(),
        };
        job.h.prepare_http(&lease, true, body.total, layout).await?;
        self.copy_span(job, &lease, wire, body.framing, span)
            .await?;
        Ok(lease)
    }

    pub(super) async fn copy_span(
        &self,
        job: &Transfer<'_>,
        lease: &Lease,
        wire: &mut Wire,
        mut framing: Framing,
        span: Span,
    ) -> Result<()> {
        let mut written = span.start;
        let mut next = span.start;
        let mut buf = Vec::new();
        'body: loop {
            if Some(written) == span.end {
                // 即使字节数正确，也必须等分块结束符或 HTTP/2 流结束，才能确认最后一段。
                if wire.available(&mut framing).await? != 0 {
                    return Err(HttpError::Range);
                }
                break;
            }
            let mut end = written
                .saturating_add(self.config.block_size.get() as u64)
                .min(span.end.unwrap_or(u64::MAX));
            if span.resumable {
                end = end.min(next.saturating_add(SYNC_BYTES));
            }
            if end == written {
                return Err(HttpError::Range);
            }
            let mut request = job.reserve(Some(lease), written..end).await?;
            while !request.remaining().is_empty() {
                buf.clear();
                let bytes = wire.read_into(&mut framing, &mut request, &mut buf).await?;
                if bytes == 0 {
                    if span.end.is_some() {
                        return Err(HttpError::Incomplete);
                    }
                    break 'body;
                }
                (request, buf) = job.h.write_chunk(request, buf, bytes, ()).await?;
                written += bytes as u64;
            }
            drop(request);
            if span.resumable && written - next >= SYNC_BYTES && Some(written) != span.end {
                job.h.sync_http_piece(lease, span.index, false).await?;
                next = written;
            }
        }
        if span.resumable {
            job.h.sync_http_piece(lease, span.index, true).await?;
        }
        Ok(())
    }
}
