//! HTTP/2 物理连接由 N1 维护寿命。客户端克隆共享发送句柄，每个任务单独持有响应流。
use super::{
    Get, HttpError, Result, Url,
    connect::Socket,
    exchange::Wire,
    wire::{Framing, Http1, MAX_FIELDS, MAX_HEAD, Response, forbidden_trailer},
};
use crate::{
    Bandwidth, Direction,
    network::{ConnectionId, Dial, Failure},
    transfer::RequestLease,
};
use ::http::{HeaderMap, Request, Version};
use bytes::{Buf, Bytes};
use h2::{
    RecvStream,
    client::{Builder, SendRequest},
};
use std::{
    collections::HashMap,
    net::SocketAddr,
    num::NonZeroUsize,
    sync::{
        Arc, Mutex,
        atomic::{AtomicU64, Ordering},
    },
    time::Duration,
};
use tokio::time::timeout;
use tokio_util::sync::CancellationToken;

type Sender = SendRequest<Bytes>;
enum Transport {
    Single(Box<dyn Socket>),
    Multiplex(Sender),
}
struct Entry {
    address: SocketAddr,  // 复用前仍须由当前请求批准
    transport: Transport, // HTTP/1 移交给唯一使用者，HTTP/2 可克隆
}

pub(super) struct Pool {
    pub profile: u64, // 隔离不同证书集、地址策略和客户端实例
    live: Mutex<HashMap<ConnectionId, Entry>>,
}
impl Pool {
    pub fn new() -> Result<Arc<Self>> {
        static NEXT: AtomicU64 = AtomicU64::new(1);
        let profile = NEXT
            .try_update(Ordering::Relaxed, Ordering::Relaxed, |v| v.checked_add(1))
            .map_err(|_| crate::Error::IdExhausted)?;
        Ok(Arc::new(Self {
            profile,
            live: Mutex::default(),
        }))
    }

    pub async fn register(
        self: &Arc<Self>,
        plan: &Dial,
        socket: Box<dyn Socket>,
        h2: bool,
        block: usize,
        streams: usize,
    ) -> std::result::Result<NonZeroUsize, Failure> {
        let id = plan.connection;
        let (transport, driver, streams) = if h2 {
            // 每流最多 16 KiB，连接额度覆盖全部已准入的流。多个受限流不能合力耗尽其他流的额度。
            // RFC 9113 §6.9.1 规定窗口最大为 2^31-1，反向约束单连接并发数以避免溢出。
            let per_stream = block.min(16 * 1024);
            let streams = streams.min(i32::MAX as usize / per_stream);
            let connection = (per_stream * streams).max(65_535) as u32;
            let mut builder = Builder::new();
            builder
                .enable_push(false)
                .initial_window_size(per_stream as u32)
                .initial_connection_window_size(connection)
                .max_header_list_size(MAX_HEAD as u32);
            let (sender, driver) = builder
                .handshake::<_, Bytes>(socket)
                .await
                .map_err(|_| Failure::Refused)?;
            let streams = NonZeroUsize::new(streams.min(sender.current_max_send_streams()))
                .ok_or(Failure::Refused)?;
            (Transport::Multiplex(sender), Some(driver), streams)
        } else {
            (Transport::Single(socket), None, NonZeroUsize::MIN)
        };
        if plan.cancel.is_cancelled() {
            return Err(Failure::Revoked);
        }
        self.live.lock().unwrap().insert(
            id,
            Entry {
                address: plan.route.address,
                transport,
            },
        );
        let pool = self.clone();
        let stop = plan.cancel.clone();
        // 使用物理连接的撤销令牌，暂停最先拨号的任务不会停止同连接上的其他任务。
        tokio::spawn(async move {
            if let Some(connection) = driver {
                tokio::select! {
                    _ = stop.cancelled() => {},
                    _ = connection => {},
                }
            } else {
                stop.cancelled().await;
            }
            pool.live.lock().unwrap().remove(&id);
        });
        Ok(streams)
    }

    pub fn take(
        &self,
        id: ConnectionId,
        approved: &[SocketAddr],
        budget: Bandwidth,
        idle: Duration,
    ) -> Result<Wire> {
        let mut live = self.live.lock().unwrap();
        let entry = live.get(&id).ok_or(HttpError::Cancelled)?;
        if !approved.contains(&entry.address) {
            return Err(HttpError::Policy);
        }
        if let Transport::Multiplex(sender) = &entry.transport {
            return Ok(Wire::Http2(Box::new(Stream {
                sender: sender.clone(),
                recv: None,
                chunk: Bytes::new(),
                budget,
                idle,
            })));
        }
        let Some(Entry {
            transport: Transport::Single(socket),
            ..
        }) = live.remove(&id)
        else {
            return Err(HttpError::Cancelled);
        };
        Ok(Wire::Http1(Http1::new(socket, budget, idle)))
    }
}

pub(super) struct Stream {
    sender: Sender,           // 独立申请一个流，等待对端并发许可
    recv: Option<RecvStream>, // 响应结束或取消时单独释放
    chunk: Bytes,             // 尚未通过正文限速的 DATA
    budget: Bandwidth,        // 内核共享限速器
    idle: Duration,           // 等待响应或下一个有效数据帧的上限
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
    async fn admit(&self, direction: Direction, n: usize) -> Result<()> {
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
        let mut sender = self
            .sender
            .clone()
            .ready()
            .await
            .map_err(|_| HttpError::Cancelled)?;
        self.admit(Direction::Upload, size).await?;
        super::exchange::check_start(&self.budget, admission).await?;
        let (response, _) = sender
            .send_request(req, true)
            .map_err(|_| HttpError::Header)?;
        let response = timeout(self.idle, response)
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
        while let Some(frame) = recv.data().await {
            self.chunk = frame.map_err(|_| HttpError::Incomplete)?;
            if !self.chunk.is_empty() {
                return Ok(());
            }
        }
        if let Some(fields) = recv.trailers().await.map_err(|_| HttpError::Incomplete)? {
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
