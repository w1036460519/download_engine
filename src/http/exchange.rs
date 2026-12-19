//! 同一套请求边界、头部校验和正文计量适用于两种 HTTP 传输。
use super::{
    HttpError, Lease, Result, Transfer, Url, mux,
    wire::{self, Framing, Response},
};
use crate::{Bandwidth, Error, Run, transfer::RequestLease};
use std::ops::Range;

// 已启动的下载在显式禁用期间保留进度。先订阅再复查，避免错过恰好发生的解禁。
// 整轮等待受 Client::run 的截止时间约束，通道撤销也能立即打断。
pub(super) async fn wait_enabled(budget: &Bandwidth, run: &Run) -> Result<()> {
    if run.is_blocked() {
        let mut changes = budget.availability();
        while run.is_blocked() {
            tokio::select! {
                _ = run.cancelled() => return Err(HttpError::Cancelled),
                changed = changes.changed() => changed.map_err(|_| HttpError::Cancelled)?,
            }
        }
    }
    Ok(())
}

impl Transfer<'_> {
    // 首个 GET 使用探测许可，收到响应后才可换成有写盘权限的正文许可。
    pub(super) async fn reserve(
        &self,
        owner: Option<&Lease>,
        span: Range<u64>,
    ) -> Result<RequestLease> {
        loop {
            let result = match owner {
                Some(lease) => lease.reserve(self.disk, span.clone(), self.deadline).await,
                None => {
                    self.probe
                        .reserve(self.disk, span.clone(), self.deadline)
                        .await
                }
            };
            match result {
                Err(Error::Blocked) => {
                    let run = owner.map_or_else(|| self.probe.run(), |lease| &lease.run);
                    wait_enabled(&self.h.bandwidth(), run).await?;
                }
                other => return Ok(other?),
            }
        }
    }
}

// 控制消息排队期间，任务、协议和全局开关都可能变化。解禁后仍需复核取消和超时。
pub(super) async fn check_start(budget: &Bandwidth, admission: &RequestLease) -> Result<()> {
    loop {
        match admission.check_start() {
            Err(Error::Blocked) => wait_enabled(budget, &admission.owner().run).await?,
            other => return Ok(other?),
        }
    }
}

#[derive(Clone, Copy)]
pub(super) enum Get<'a> {
    Full,
    Range {
        start: u64,           // 包含的首字节
        end: Option<u64>,     // 不包含的末端，空值表示一直取到文件尾
        tag: Option<&'a str>, // 初次探测尚无版本
    },
}
impl<'a> Get<'a> {
    pub fn header(self) -> Option<String> {
        match self {
            Self::Full => None,
            Self::Range { start, end, .. } => Some(match end {
                Some(n) => format!("bytes={start}-{}", n - 1),
                None => format!("bytes={start}-"),
            }),
        }
    }
    pub fn tag(self) -> Result<Option<&'a str>> {
        match self {
            Self::Range { tag: Some(tag), .. } if wire::strong_tag(tag) => Ok(Some(tag)),
            Self::Range { tag: Some(_), .. } => Err(HttpError::Range),
            _ => Ok(None),
        }
    }
}

pub(super) enum Wire {
    Http1(wire::Http1),
    Http2(Box<mux::Stream>),
}
impl Wire {
    pub async fn request(
        &mut self,
        url: &Url,
        get: Get<'_>,
        admission: &RequestLease,
    ) -> Result<Response> {
        match self {
            Self::Http1(w) => w.request(url, get, admission).await,
            Self::Http2(w) => w.request(url, get, admission).await,
        }
    }
    pub async fn available(&mut self, framing: &mut Framing) -> Result<usize> {
        match self {
            Self::Http1(w) => w.available(framing).await,
            Self::Http2(w) => w.available(framing).await,
        }
    }
    // 只有套接字数据已就绪才申请令牌。短读按实际长度结算，HTTP/2 也只返还这部分容量。
    pub async fn fill(
        &mut self,
        framing: &mut Framing,
        request: &mut RequestLease,
    ) -> Result<Vec<u8>> {
        let mut buf = Vec::new();
        let range = request.remaining();
        buf.try_reserve_exact((range.end - range.start) as usize)
            .map_err(|_| crate::Error::Busy)?;
        while !request.remaining().is_empty() {
            let ready = self.available(framing).await?;
            if ready == 0 {
                break;
            }
            let bytes = match self {
                Self::Http1(w) => w.reader.buffer(),
                Self::Http2(w) => w.buffer(),
            };
            let used = request
                .transfer(ready, |grant| {
                    buf.extend_from_slice(&bytes[..grant]);
                    Ok(grant)
                })
                .await?;
            match self {
                Self::Http1(w) => w.consume(framing, used),
                Self::Http2(w) => w.consume(framing, used)?,
            }
        }
        Ok(buf)
    }
}
