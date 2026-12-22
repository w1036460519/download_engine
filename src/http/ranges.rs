//! 同一最终 URL 的并行区间。获取窗口与收取响应同时推进，按偏移提交连续断点。
use super::{
    ChannelLease, Client, Evidence, Get, HttpError, Lease, NetworkError, Result, Transfer, Url,
    Wire,
    exchange::wait_enabled,
    representation_digest,
    wire::{Body, Framing},
};
use crate::{storage::Unit, transfer::RequestLease};
use futures_util::{StreamExt, future::OptionFuture, stream::FuturesUnordered};
use sha2::{Digest, Sha256};
use std::{collections::BTreeMap, ops::Range};

type Lane = (ChannelLease, Wire);

pub(super) struct Plan<'a> {
    client: &'a Client,    // 同一 TLS 和访问策略
    job: &'a Transfer<'a>, // 任务上下文和总时限
    url: &'a Url,          // 已完成重定向的单一来源
    epoch: u64,            // 本次解析的网络版本
    total: u64,            // 首段确认的总长
    tag: &'a str,          // 后续每段都必须匹配的强 ETag
}

struct Block {
    window: RequestLease, // 即使先于前一块到达，也持有内存和磁盘窗口
    bytes: Vec<u8>,       // 区间正文
}
enum Reply {
    Part(Block, Option<Lane>),
    Replace(Lane, Body),
    Restart,
}

impl<'a> Plan<'a> {
    pub fn new(
        client: &'a Client,
        job: &'a Transfer<'a>,
        url: &'a Url,
        epoch: u64,
        total: u64,
        tag: &'a str,
    ) -> Self {
        Self {
            client,
            job,
            url,
            epoch,
            total,
            tag,
        }
    }

    fn span(&self, start: u64) -> Range<u64> {
        start
            ..start
                .saturating_add(self.client.config.block_size.get() as u64)
                .min(self.total)
    }

    async fn prepare(
        &self,
        owner: &Lease,
        spare: Option<Lane>,
        span: Range<u64>,
    ) -> Result<(Lane, RequestLease)> {
        wait_enabled(&self.job.h.bandwidth(), &owner.run).await?;
        self.client.check_target(self.url)?;
        let lane = match spare {
            Some(lane) => lane,
            None => self.client.open(self.job, self.url, self.epoch).await?,
        };
        let lease = lane.0.bind(owner.clone())?;
        let window = lease
            .reserve(self.job.disk, span, self.job.deadline)
            .await?;
        Ok((lane, window))
    }

    async fn fetch(
        &self,
        (channel, mut wire): Lane,
        mut window: RequestLease,
        first: Option<Framing>,
    ) -> Result<Reply> {
        let span = window.interval();
        let work = async {
            let mut framing = if let Some(initial) = first {
                initial
            } else {
                let get = Get::Range {
                    start: span.start,
                    end: Some(span.end),
                    tag: Some(self.tag),
                };
                let head = wire.request(self.url, get, &window).await?;
                match head.status {
                    206 => {
                        let (total, tag) = head.interval(span.start, Some(span.end))?;
                        if total != self.total || tag != Some(self.tag) {
                            return Err(HttpError::Range);
                        }
                        head.framing()
                    }
                    200 => {
                        return Ok(Reply::Replace(
                            (channel.clone(), wire),
                            head.body(None, representation_digest(self.url))?,
                        ));
                    }
                    416 => return Ok(Reply::Restart),
                    _ => return Err(head.error()),
                }
            };
            let bytes = wire.fill(&mut framing, &mut window).await?;
            if !window.remaining().is_empty() {
                return Err(HttpError::Incomplete);
            }
            if wire.available(&mut framing).await? != 0 {
                return Err(HttpError::Range);
            }
            let reuse = matches!(wire, Wire::Http2(_)).then(|| (channel.clone(), wire));
            Ok(Reply::Part(Block { window, bytes }, reuse))
        };
        tokio::select! {
            biased;
            _ = channel.cancelled() => Err(HttpError::Cancelled),
            result = work => result,
        }
    }

    async fn commit(&self, owner: &Lease, block: Block) -> Result<u64> {
        let range = block.window.interval();
        let end = range.end;
        let proof = (end < self.total).then(|| Unit {
            range,
            sha256: Sha256::digest(&block.bytes).into(),
            evidence: Evidence::Http {
                representation: representation_digest(self.url),
                strong_etag: self.tag.to_owned(),
            },
        });
        self.job.h.write(block.window, block.bytes).await?;
        if let Some(unit) = proof {
            self.job.h.verify_unit(owner, unit).await?;
        }
        Ok(end)
    }

    // 元数据探测已收到首段头，沿用该流读取第一段。其余流必须等版本和总长确定后才能发请求。
    pub async fn run(
        &self,
        channel: ChannelLease,
        wire: Wire,
        start: u64,
        framing: Framing,
    ) -> Result<Option<Lease>> {
        let lease = self.job.h.download_ready(self.job.id).await?;
        wait_enabled(&self.job.h.bandwidth(), &lease.run).await?;
        self.job
            .h
            .prepare_http(&lease, start, Some(self.total))
            .await?;
        let span = self.span(start);
        let (lane, window) = self
            .prepare(&lease, Some((channel, wire)), span.clone())
            .await?;
        let reply = self.fetch(lane, window, Some(framing)).await?;
        let Reply::Part(block, spare) = reply else {
            return Err(HttpError::Range);
        };
        let next = self.commit(&lease, block).await?;
        // 并发区间全部退出后，才可以使用服务器返回的新表示覆盖旧文件。
        match self.pipeline(&lease, next, spare).await? {
            None => Ok(Some(lease)),
            Some(Reply::Restart) => Ok(None),
            Some(Reply::Replace((channel, mut wire), body)) => {
                drop(lease);
                tokio::select! {
                    biased;
                    _ = channel.cancelled() => Err(HttpError::Cancelled),
                    result = self.client.copy(self.job, &channel, &mut wire, body) => result.map(Some),
                }
            }
            Some(Reply::Part(..)) => Err(HttpError::Range),
        }
    }

    async fn pipeline(
        &self,
        lease: &Lease,
        mut next: u64,
        mut spare: Option<Lane>,
    ) -> Result<Option<Reply>> {
        let mut committed = next;
        let mut pending = FuturesUnordered::new();
        let mut received = BTreeMap::new();
        let mut opening = None;
        let mut constrained = false;
        while committed < self.total {
            // 只按偏移顺序申请窗口。等待下一个窗口期间继续消费在途响应，防止资源互等。
            if opening.is_none()
                && !constrained
                && next < self.total
                && pending.len() + received.len() < self.client.parallelism.get()
            {
                opening = Some(Box::pin(self.prepare(lease, spare.take(), self.span(next))));
            }
            tokio::select! {
                Some(result) = OptionFuture::from(opening.as_mut()), if opening.is_some() => {
                    opening = None;
                    match result {
                        Ok((lane, window)) => {
                            next = window.interval().end;
                            pending.push(self.fetch(lane, window, None));
                        }
                        Err(HttpError::Network(NetworkError::Capacity)) if !pending.is_empty() => {
                            constrained = true;
                        }
                        Err(HttpError::Network(NetworkError::Capacity)) => {
                            if let Some(until) = self.job.h.network().dial_retry() {
                                tokio::time::sleep_until(until).await;
                            } else {
                                return Err(NetworkError::Capacity.into());
                            }
                        }
                        Err(e) => return Err(e),
                    }
                }
                Some(result) = pending.next(), if !pending.is_empty() => {
                    constrained = false;
                    match result? {
                        Reply::Part(block, reuse) => {
                            if reuse.is_some() {
                                spare = reuse;
                            }
                            received.insert(block.window.interval().start, block);
                            while let Some(block) = received.remove(&committed) {
                                committed = self.commit(lease, block).await?;
                            }
                        }
                        other => return Ok(Some(other)),
                    }
                }
            }
        }
        Ok(None)
    }
}
