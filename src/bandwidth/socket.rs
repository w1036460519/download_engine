//! 套接字边界计量独立于限速和分享记账。每个引擎仅保留固定的分类计数，不保存地址。
use super::{Activity, Bandwidth, Direction, Protocol, Scope};
use std::{
    io::{self, IoSlice},
    pin::Pin,
    sync::{
        Arc,
        atomic::{AtomicU64, Ordering::Relaxed},
    },
    task::{Context, Poll, ready},
};
use tokio::io::{AsyncRead, AsyncWrite, ReadBuf};

#[derive(Debug, Default, Clone, Copy, PartialEq, Eq, serde::Serialize, serde::Deserialize)]
pub struct SocketBytes {
    pub received: u128,
    pub sent: u128,
}

/// 全引擎本次运行的 BT 流量。TCP 为套接字字节，UDP 为报文负载。计入加密、握手和 µTP 重发。
/// 不含 DNS、IP/TCP/UDP 首部、内核 TCP 重传或未交付到套接字的包。
#[derive(Debug, Clone, Copy, PartialEq, Eq, serde::Serialize)]
pub struct BtTraffic {
    pub tracker_http: SocketBytes, // 包含 HTTPS 的 TLS 流量
    pub tracker_udp: SocketBytes,
    pub peer_tcp: SocketBytes,
    pub peer_utp: SocketBytes,
    pub dht: SocketBytes,
    pub total: SocketBytes, // 严格由上面五项求和
    pub body: SocketBytes,  // 正文限速器已结算量，单列对照，不累加到 total
}

#[derive(Default)]
struct Counts {
    activity: Arc<Activity>,
    received: AtomicU64,
    sent: AtomicU64,
}

#[derive(Clone, Default)]
pub(crate) struct Meter(Arc<Counts>);

pub(crate) struct Meters {
    pub activity: Arc<Activity>,
    pub tracker_http: Meter,
    pub tracker_udp: Meter,
    pub peer_tcp: Meter,
    pub peer_utp: Meter,
    pub dht: Meter,
}

impl Default for Meters {
    fn default() -> Self {
        let activity = Arc::<Activity>::default();
        let meter = || {
            Meter(Arc::new(Counts {
                activity: activity.clone(),
                ..Counts::default()
            }))
        };
        Self {
            tracker_http: meter(),
            tracker_udp: meter(),
            peer_tcp: meter(),
            peer_utp: meter(),
            dht: meter(),
            activity,
        }
    }
}

impl Meter {
    pub fn received(&self, n: usize) {
        if n != 0 {
            self.0.received.fetch_add(n as u64, Relaxed);
            self.0.activity.socket();
        }
    }

    pub fn sent(&self, n: usize) {
        if n != 0 {
            self.0.sent.fetch_add(n as u64, Relaxed);
            self.0.activity.socket();
        }
    }

    pub(crate) fn snapshot(&self) -> SocketBytes {
        SocketBytes {
            received: self.0.received.load(Relaxed).into(),
            sent: self.0.sent.load(Relaxed).into(),
        }
    }
}

impl Bandwidth {
    pub fn bt_traffic(&self) -> BtTraffic {
        let tracker_http = self.sockets.tracker_http.snapshot();
        let tracker_udp = self.sockets.tracker_udp.snapshot();
        let peer_tcp = self.sockets.peer_tcp.snapshot();
        let peer_utp = self.sockets.peer_utp.snapshot();
        let dht = self.sockets.dht.snapshot();
        let mut total = SocketBytes::default();
        for flow in [tracker_http, tracker_udp, peer_tcp, peer_utp, dht] {
            total.received += flow.received;
            total.sent += flow.sent;
        }
        let body = |dir| self.usage(Scope::Protocol(Protocol::Bt, dir)).transferred;
        BtTraffic {
            tracker_http,
            tracker_udp,
            peer_tcp,
            peer_utp,
            dht,
            total,
            body: SocketBytes {
                received: body(Direction::Download),
                sent: body(Direction::Upload),
            },
        }
    }
}

// 放在 TLS/MSE 之下，按每次完成的短读写累计，取消、失败和切分流时也不丢掉已收发的前缀。
pub(crate) struct Counted<S> {
    pub inner: S,
    pub meter: Option<Meter>,
}

impl<S> From<S> for Counted<S> {
    fn from(inner: S) -> Self {
        Self { inner, meter: None }
    }
}

impl<S> Counted<S> {
    pub fn new(inner: S, meter: &Meter) -> Self {
        Self {
            inner,
            meter: Some(meter.clone()),
        }
    }

    pub fn record_read(&self, n: usize) {
        if let Some(m) = &self.meter {
            m.received(n);
        }
    }

    pub fn record_write(&self, n: usize) {
        if let Some(m) = &self.meter {
            m.sent(n);
        }
    }
}

impl<S: AsyncRead + Unpin> AsyncRead for Counted<S> {
    fn poll_read(
        self: Pin<&mut Self>,
        cx: &mut Context<'_>,
        buf: &mut ReadBuf<'_>,
    ) -> Poll<io::Result<()>> {
        let this = self.get_mut();
        let before = buf.filled().len();
        ready!(Pin::new(&mut this.inner).poll_read(cx, buf))?;
        this.record_read(buf.filled().len() - before);
        Poll::Ready(Ok(()))
    }
}

impl<S: AsyncWrite + Unpin> AsyncWrite for Counted<S> {
    fn poll_write(
        self: Pin<&mut Self>,
        cx: &mut Context<'_>,
        buf: &[u8],
    ) -> Poll<io::Result<usize>> {
        let this = self.get_mut();
        let n = ready!(Pin::new(&mut this.inner).poll_write(cx, buf))?;
        this.record_write(n);
        Poll::Ready(Ok(n))
    }

    fn poll_write_vectored(
        self: Pin<&mut Self>,
        cx: &mut Context<'_>,
        bufs: &[IoSlice<'_>],
    ) -> Poll<io::Result<usize>> {
        let this = self.get_mut();
        let n = ready!(Pin::new(&mut this.inner).poll_write_vectored(cx, bufs))?;
        this.record_write(n);
        Poll::Ready(Ok(n))
    }

    fn is_write_vectored(&self) -> bool {
        self.inner.is_write_vectored()
    }

    fn poll_flush(self: Pin<&mut Self>, cx: &mut Context<'_>) -> Poll<io::Result<()>> {
        Pin::new(&mut self.get_mut().inner).poll_flush(cx)
    }

    fn poll_shutdown(self: Pin<&mut Self>, cx: &mut Context<'_>) -> Poll<io::Result<()>> {
        Pin::new(&mut self.get_mut().inner).poll_shutdown(cx)
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use tokio::io::{AsyncReadExt, AsyncWriteExt};

    #[test]
    fn shared_socket_totals_signal_once_per_read_without_dirtying_tasks() {
        let bw = Bandwidth::new();
        let meters = &bw.sockets;
        let mut wake = meters.activity.subscribe();
        meters.peer_tcp.received(0);
        assert!(!wake.has_changed().unwrap());
        meters.tracker_http.sent(23);
        assert!(wake.has_changed().unwrap());
        wake.borrow_and_update();
        meters.tracker_udp.sent(17);
        meters.peer_tcp.received(1);
        meters.peer_utp.received(2);
        meters.dht.received(3);
        assert!(!wake.has_changed().unwrap());
        assert_eq!(meters.activity.take(), Some(Default::default()));
        assert_eq!(
            bw.bt_traffic().total,
            SocketBytes {
                sent: 40,
                received: 6
            }
        );
        assert!(!wake.has_changed().unwrap());
        meters.dht.sent(1);
        assert!(wake.has_changed().unwrap());
    }

    #[tokio::test]
    async fn cancelled_and_failed_io_preserve_only_the_transferred_prefix() {
        let meter = Meter::default();
        let (stream, mut remote) = tokio::io::duplex(3);
        let mut socket = Counted::new(stream, &meter);
        tokio::select! {
            biased;
            _ = socket.write_all(b"longer") => panic!("expected backpressure"),
            _ = std::future::ready(()) => {}
        }
        assert_eq!(meter.snapshot().sent, 3);
        let mut buf = [0u8; 3];
        remote.read_exact(&mut buf).await.unwrap();
        assert_eq!(&buf, b"lon");
        let n = socket
            .write_vectored(&[IoSlice::new(b"x"), IoSlice::new(b"yzz")])
            .await
            .unwrap();
        assert!((1..=3).contains(&n));
        remote.write_all(b"ab").await.unwrap();
        drop(remote);
        let err = socket.read_exact(&mut buf).await.unwrap_err();
        assert_eq!(err.kind(), io::ErrorKind::UnexpectedEof);
        assert!(socket.write_all(b"q").await.is_err());
        assert_eq!(
            meter.snapshot(),
            SocketBytes {
                received: 2,
                sent: 3 + n as u128
            }
        );
    }
}
