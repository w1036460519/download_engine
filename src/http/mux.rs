//! 每个 HTTP/2 请求独占一条连接。只在等待响应头或正文时驱动该连接。
use super::{
    Get, HttpError, Result, Url,
    connect::Socket,
    exchange::Wire,
    wire::{Framing, MAX_FIELDS, MAX_HEAD, Response, forbidden_trailer},
};
use crate::{Bandwidth, Direction, network::Failure, transfer::RequestLease};
use ::http::{HeaderMap, Request, Version};
use bytes::{Buf, Bytes};
use h2::{
    RecvStream,
    client::{Builder, Connection, SendRequest},
};
use std::{
    sync::atomic::{AtomicU64, Ordering},
    time::Duration,
};
use tokio::time::timeout;
use tokio_util::sync::CancellationToken;

/// 将不同证书集和访问策略的客户端分配到各自的网络上下文。
pub(super) fn profile() -> Result<u64> {
    static NEXT: AtomicU64 = AtomicU64::new(1);
    NEXT.try_update(Ordering::Relaxed, Ordering::Relaxed, |v| v.checked_add(1))
        .map_err(|_| crate::Error::IdExhausted.into())
}

type Driver = Connection<Box<dyn Socket>, Bytes>;

pub(super) struct Stream {
    sender: Option<SendRequest<Bytes>>, // 只允许发送一次 GET
    driver: Option<Driver>,             // 随请求释放，写盘期间不读取套接字
    recv: Option<RecvStream>,
    chunk: Bytes, // 尚未通过正文限速的 DATA
    budget: Bandwidth,
    idle: Duration,
}

pub(super) async fn open(
    socket: Box<dyn Socket>,
    block: usize,
    budget: Bandwidth,
    idle: Duration,
) -> std::result::Result<Wire, Failure> {
    let (sender, driver) = Builder::new()
        .enable_push(false)
        .initial_window_size(block.min(16 * 1024) as u32)
        .max_header_list_size(MAX_HEAD as u32)
        .handshake::<_, Bytes>(socket)
        .await
        .map_err(|_| Failure::Refused)?;
    Ok(Wire::Http2(Box::new(Stream {
        sender: Some(sender),
        driver: Some(driver),
        recv: None,
        chunk: Bytes::new(),
        budget,
        idle,
    })))
}

/// 数据已就绪时优先消费。驱动退出后仍可读到已收到的最后一帧或协议错误。
async fn drive<T>(driver: &mut Option<Driver>, read: impl Future<Output = T>) -> T {
    tokio::pin!(read);
    if let Some(connection) = driver {
        tokio::select! {
            biased;
            result = &mut read => return result,
            _ = connection => {}
        }
        *driver = None;
    }
    read.await
}

fn header_size(fields: &HeaderMap, base: usize) -> Result<usize> {
    let size = fields.iter().fold(base, |sum, (k, v)| {
        sum.saturating_add(k.as_str().len() + v.len() + 32)
    });
    if fields.len() > MAX_FIELDS || size > MAX_HEAD {
        return Err(HttpError::Header);
    }
    Ok(size)
}

impl Stream {
    async fn admit(&mut self, direction: Direction, n: usize) -> Result<()> {
        self.budget
            .control_message(direction, n, &CancellationToken::new(), || Ok(()))
            .await?;
        Ok(())
    }

    pub async fn request(
        &mut self,
        url: &Url,
        get: Get<'_>,
        admission: &RequestLease,
    ) -> Result<Response> {
        let mut builder = Request::get(url.as_str())
            .version(Version::HTTP_2)
            .header("accept-encoding", "identity");
        if let Some(range) = get.header() {
            builder = builder.header("range", range);
            if let Some(tag) = get.tag()? {
                builder = builder.header("if-range", tag);
            }
        }
        let req = builder.body(()).map_err(|_| HttpError::Header)?;
        // 以解压后的字段列表计控制预算，不将 DATA 重复计入控制消息。
        let size = header_size(req.headers(), url.as_str().len() + 4 * 32 + 32)?;
        let sender = self.sender.take().ok_or(HttpError::Cancelled)?;
        let mut sender = drive(&mut self.driver, sender.ready())
            .await
            .map_err(|_| HttpError::Cancelled)?;
        self.admit(Direction::Upload, size).await?;
        super::exchange::check_start(&self.budget, admission).await?;
        let (response, _) = sender
            .send_request(req, true)
            .map_err(|_| HttpError::Header)?;
        let response = timeout(self.idle, drive(&mut self.driver, response))
            .await
            .map_err(|_| HttpError::Timeout)?
            .map_err(|_| HttpError::Header)?;
        let (parts, body) = response.into_parts();
        self.admit(Direction::Download, header_size(&parts.headers, 42)?)
            .await?;
        let response = Response::from_fields(parts.status.as_u16(), false, |name| {
            let mut values = parts.headers.get_all(name).iter();
            let value = values.next();
            if values.next().is_some() {
                return Err(HttpError::Header);
            }
            value
                .map(|v| std::str::from_utf8(v.as_bytes()).map_err(|_| HttpError::Header))
                .transpose()
        })?;
        self.recv = Some(body);
        Ok(response)
    }

    async fn next(&mut self) -> Result<()> {
        let recv = self.recv.as_mut().ok_or(HttpError::Header)?;
        while let Some(frame) = drive(&mut self.driver, recv.data()).await {
            self.chunk = frame.map_err(|_| HttpError::Incomplete)?;
            if !self.chunk.is_empty() {
                return Ok(());
            }
        }
        if let Some(fields) = drive(&mut self.driver, recv.trailers())
            .await
            .map_err(|_| HttpError::Incomplete)?
        {
            self.admit(Direction::Download, header_size(&fields, 1)?)
                .await?;
            if fields.keys().any(|name| forbidden_trailer(name.as_str())) {
                return Err(HttpError::Header);
            }
        }
        self.recv = None;
        Ok(())
    }

    pub async fn available(&mut self, framing: &mut Framing) -> Result<usize> {
        if self.chunk.is_empty() && self.recv.is_some() {
            timeout(self.idle, self.next())
                .await
                .map_err(|_| HttpError::Timeout)??;
        }
        let n = self.chunk.len();
        match framing {
            Framing::Fixed(left) if n as u64 > *left => Err(HttpError::Range),
            Framing::Fixed(left) if *left > 0 && n == 0 => Err(HttpError::Incomplete),
            _ => Ok(n),
        }
    }
    pub fn buffer(&self) -> &[u8] {
        &self.chunk
    }
    pub fn consume(&mut self, framing: &mut Framing, n: usize) -> Result<()> {
        self.chunk.advance(n);
        if let Framing::Fixed(left) = framing {
            *left -= n as u64;
        }
        self.recv
            .as_mut()
            .ok_or(HttpError::Incomplete)?
            .flow_control()
            .release_capacity(n)
            .map_err(|_| HttpError::Incomplete)?;
        Ok(())
    }
}
