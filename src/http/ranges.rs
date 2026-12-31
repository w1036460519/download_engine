//! 一个 HTTP Piece 独占一个连接和写入游标。响应之间不等待前缀，也不缓存整片数据。
use super::{
    ChannelLease, Client, Evidence, Get, HttpError, HttpLayout, HttpPiece, Lease, NetworkError,
    Result, Transfer, Url, Wire,
    body::Span,
    exchange::wait_enabled,
    representation_digest,
    wire::{Body, Framing},
};
use futures_util::{StreamExt, stream::FuturesUnordered};
use std::collections::VecDeque;
use tokio::time::{Instant, sleep_until};

struct Deferred {
    at: Instant,
    index: usize,
    reason: HttpError,
}

type Lane = (ChannelLease, Wire);
type First = (Lane, Framing);

pub(super) struct Plan<'a> {
    client: &'a Client,
    job: &'a Transfer<'a>,
    url: &'a Url,
    epoch: u64,
    total: u64,
    tag: &'a str,
}

enum Reply {
    Done,
    Replace(Box<Lane>, Body),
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

    async fn fetch(
        &self,
        owner: &Lease,
        index: usize,
        piece: HttpPiece,
        first: Option<First>,
        failures: u8,
    ) -> Result<Reply> {
        let span = piece.remaining();
        let (channel, mut wire, framing) = match first {
            Some(((channel, wire), framing)) => (channel, wire, Some(framing)),
            None => {
                wait_enabled(&self.job.h.bandwidth(), &owner.run).await?;
                self.client.check_target(self.url)?;
                let (channel, wire) = self
                    .client
                    .open(self.job, self.url, self.epoch, failures)
                    .await?;
                (channel, wire, None)
            }
        };
        let lease = channel.bind(owner.clone())?;
        let work = async {
            let framing = if let Some(framing) = framing {
                framing
            } else {
                let get = Get::Range {
                    start: span.start,
                    end: Some(span.end),
                    tag: Some(self.tag),
                };
                // 长区间只需占用一个普通窗口，响应头到达就释放，正文分批取得窗口。
                let end = span.end.min(
                    span.start
                        .saturating_add(self.client.config.block_size.get() as u64),
                );
                let window = self.job.reserve(Some(&lease), span.start..end).await?;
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
                            Box::new((channel.clone(), wire)),
                            head.body(representation_digest(self.url))?,
                        ));
                    }
                    416 => return Ok(Reply::Restart),
                    _ => return Err(head.error()),
                }
            };
            let body = Span {
                index,
                start: span.start,
                end: Some(span.end),
                resumable: true,
            };
            self.client
                .copy_span(self.job, &lease, &mut wire, framing, body)
                .await?;
            Ok(Reply::Done)
        };
        let result = tokio::select! {
            biased;
            _ = channel.cancelled() => Err(HttpError::Cancelled),
            result = work => result,
        };
        // 网络中断时先提交本片已写入的前缀，不必等待其他片。任务取消由外层统一收尾。
        if let Err(HttpError::Incomplete | HttpError::Timeout | HttpError::Io(_)) = result {
            self.job.h.sync_http_piece(owner, index, false).await?;
        }
        result
    }

    pub async fn run(
        &self,
        lane: Lane,
        framing: Framing,
        previous: Option<&HttpLayout>,
        end: u64,
    ) -> Result<Option<Lease>> {
        let lease = self.job.lease().await?;
        wait_enabled(&self.job.h.bandwidth(), &lease.run).await?;
        let mut layout = previous.cloned().unwrap_or_else(|| {
            HttpLayout::new(
                self.total,
                self.client.parallelism.get(),
                Evidence::Http {
                    representation: representation_digest(self.url),
                    strong_etag: self.tag.to_owned(),
                },
            )
        });
        let resumed: u64 = layout.pieces.iter().map(|p| p.next - p.start).sum();
        crate::diagnostics::http(
            self.job.id,
            "ranges",
            false,
            format_args!(
                "total={} pieces={} resumed_bytes={resumed}",
                self.total,
                layout.pieces.len()
            ),
        );
        self.job
            .h
            .prepare_http(
                &lease,
                previous.is_none(),
                Some(self.total),
                Some(layout.clone()),
            )
            .await?;
        let mut first = Some((lane, framing));
        if previous.is_none() {
            // 初次探测的正文也属于首片，提交后只请求剩余部分。先释放探测连接再开新连接。
            let probe = HttpPiece {
                start: 0,
                end,
                next: 0,
                written: 0,
            };
            self.fetch(&lease, 0, probe, first.take(), 0).await?;
            layout.pieces[0].next = end;
        }
        match self.pipeline(&lease, layout, first).await? {
            Reply::Done => Ok(Some(lease)),
            Reply::Restart => Ok(None),
            Reply::Replace(lane, body) => {
                crate::diagnostics::http(
                    self.job.id,
                    "fallback",
                    true,
                    format_args!("reason=FullResponse"),
                );
                let (channel, mut wire) = *lane;
                // pipeline 已经释放其他连接。prepare_http 会等最后一次在途写入结束。
                tokio::select! {
                    biased;
                    _ = channel.cancelled() => Err(HttpError::Cancelled),
                    result = self.client.copy(self.job, &channel, &mut wire, body) => result.map(Some),
                }
            }
        }
    }

    async fn pipeline(
        &self,
        lease: &Lease,
        layout: HttpLayout,
        mut first: Option<First>,
    ) -> Result<Reply> {
        let mut failures = vec![0u8; layout.pieces.len()];
        let mut delayed: Vec<Deferred> = Vec::new();
        let mut queue: VecDeque<_> = layout
            .pieces
            .into_iter()
            .enumerate()
            .filter(|(_, piece)| piece.next < piece.end)
            .collect();
        let mut pending = FuturesUnordered::new();
        let mut error = None;
        let mut constrained = false;
        loop {
            while !constrained && pending.len() < self.client.parallelism.get() {
                let Some((index, piece)) = queue.pop_front() else {
                    break;
                };
                let response = first.take();
                let count = failures[index];
                pending.push(async move {
                    (
                        index,
                        piece,
                        self.fetch(lease, index, piece, response, count).await,
                    )
                });
            }
            // 所有分片都在等待时，由任务层释放下载名额并统一重试。
            if pending.is_empty() {
                return error
                    .or_else(|| delayed.first().map(|d| d.reason))
                    .map_or(Ok(Reply::Done), Err);
            }
            let due = delayed
                .iter()
                .enumerate()
                .min_by_key(|(_, d)| d.at)
                .map(|(i, d)| (i, d.at));
            let (index, piece, result) = tokio::select! {
                Some(completed) = pending.next() => completed,
                Some(i) = async {
                    let (i, at) = due?;
                    sleep_until(at).await;
                    Some(i)
                }, if !constrained && due.is_some() && pending.len() < self.client.parallelism.get() => {
                    let retry = delayed.swap_remove(i);
                    let index = retry.index;
                    // 游标在收包失败后已经独立同步。末帧尚未确认时，交还任务重建布局。
                    let pieces = self.job.h.http_pieces(self.job.id).await?;
                    let piece = pieces.get(index).copied().ok_or(crate::Error::Stale)?;
                    let cooling = matches!(retry.reason,HttpError::Network(NetworkError::RetryAt(_)));
                    if piece.written != piece.next || (!cooling && !self.job.attempt.charge()) {
                        error.get_or_insert(retry.reason);
                        continue;
                    }
                    if !cooling { failures[index] = failures[index].saturating_add(1); }
                    queue.push_back((index, piece));
                    continue;
                }
            };
            constrained = false;
            match result {
                Ok(Reply::Done) => {}
                Ok(change) => return Ok(change),
                Err(HttpError::Network(NetworkError::Capacity)) => {
                    // 连接额度不足时，优先等已在传输的片完成，避免忙轮询。
                    queue.push_front((index, piece));
                    if !pending.is_empty() {
                        constrained = true;
                    } else if let Some(until) = self.job.h.network().task_dial_retry(self.job.id) {
                        tokio::time::sleep_until(until).await;
                    } else {
                        return Err(NetworkError::Capacity.into());
                    }
                }
                Err(e @ (HttpError::Kernel(_) | HttpError::Cancelled)) => return Err(e),
                Err(e) => {
                    crate::diagnostics::http(
                        self.job.id,
                        "range_failed",
                        true,
                        format_args!(
                            "piece={index} offset={} end={} reason={e:?}",
                            piece.next, piece.end
                        ),
                    );
                    // 服务器要求等待时立即停止本轮。外层会刷盘，不能让早先的断流覆盖重试期限。
                    if matches!(e, HttpError::RetryAfter { .. }) {
                        return Err(e);
                    }
                    if let Some(at) = self.job.attempt.retry_at(e, failures[index]) {
                        delayed.push(Deferred {
                            index,
                            at,
                            reason: e,
                        });
                    } else {
                        error.get_or_insert(e);
                    }
                }
            }
        }
    }
}
