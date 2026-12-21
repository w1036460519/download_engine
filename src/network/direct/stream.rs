//! 两种可靠字节流共用 BT 握手和短写边界。只有传输层知道如何等待可读、可写。
use crate::{Bandwidth, bandwidth::Counted, network::utp};
use std::{
    io::{self, IoSlice},
    net::SocketAddr,
    pin::Pin,
    task::{Context, Poll},
};
use tokio::{
    io::{AsyncRead, AsyncReadExt, AsyncWriteExt, ReadBuf},
    net::{
        TcpStream,
        tcp::{OwnedReadHalf, OwnedWriteHalf},
    },
};

pub(crate) enum Stream {
    Tcp(Counted<TcpStream>),
    Utp(utp::Stream),
}
pub(crate) enum ReadHalf {
    Tcp(Counted<OwnedReadHalf>),
    Utp(utp::Stream),
}
pub(crate) enum WriteHalf {
    Tcp(Counted<OwnedWriteHalf>),
    Utp(utp::Stream),
}
impl Stream {
    pub(crate) fn bt_tcp(stream: TcpStream, budget: &Bandwidth) -> Self {
        Self::Tcp(Counted::new(stream, &budget.sockets.peer_tcp))
    }

    pub(crate) async fn start(&self) -> io::Result<()> {
        match self {
            Self::Tcp(s) => s.inner.set_nodelay(true),
            Self::Utp(s) => s.start().await,
        }
    }
    pub(crate) fn local_addr(&self) -> io::Result<SocketAddr> {
        match self {
            Self::Tcp(s) => s.inner.local_addr(),
            Self::Utp(s) => s.local(),
        }
    }
    pub(crate) fn peer_addr(&self) -> io::Result<SocketAddr> {
        match self {
            Self::Tcp(s) => s.inner.peer_addr(),
            Self::Utp(s) => Ok(s.remote()),
        }
    }
    pub(crate) async fn read_exact(&mut self, b: &mut [u8]) -> io::Result<usize> {
        match self {
            Self::Tcp(s) => s.read_exact(b).await,
            Self::Utp(s) => s.read_exact(b).await,
        }
    }
    pub(crate) async fn write_all(&mut self, b: &[u8]) -> io::Result<()> {
        match self {
            Self::Tcp(s) => s.write_all(b).await,
            Self::Utp(s) => s.write_all(b).await,
        }
    }
    pub(crate) fn utp(&self) -> Option<utp::Stream> {
        match self {
            Self::Tcp(_) => None,
            Self::Utp(s) => Some(s.clone()),
        }
    }
    pub(crate) fn into_split(self) -> (ReadHalf, WriteHalf) {
        match self {
            Self::Tcp(s) => {
                let (r, w) = s.inner.into_split();
                (
                    ReadHalf::Tcp(Counted {
                        inner: r,
                        meter: s.meter.clone(),
                    }),
                    WriteHalf::Tcp(Counted {
                        inner: w,
                        meter: s.meter,
                    }),
                )
            }
            Self::Utp(s) => (ReadHalf::Utp(s.clone()), WriteHalf::Utp(s)),
        }
    }
}
impl ReadHalf {
    pub(crate) async fn readable(&self) -> io::Result<()> {
        match self {
            Self::Tcp(s) => s.inner.readable().await,
            Self::Utp(s) => s.readable().await,
        }
    }
    pub(crate) fn try_read(&self, b: &mut [u8]) -> io::Result<usize> {
        match self {
            Self::Tcp(s) => s.inner.try_read(b).inspect(|&n| s.record_read(n)),
            Self::Utp(s) => s.try_read(b),
        }
    }
}
impl AsyncRead for ReadHalf {
    fn poll_read(
        self: Pin<&mut Self>,
        cx: &mut Context<'_>,
        buf: &mut ReadBuf<'_>,
    ) -> Poll<io::Result<()>> {
        match self.get_mut() {
            Self::Tcp(s) => Pin::new(s).poll_read(cx, buf),
            Self::Utp(s) => Pin::new(s).poll_read(cx, buf),
        }
    }
}
impl WriteHalf {
    pub(crate) async fn writable(&self) -> io::Result<()> {
        match self {
            Self::Tcp(s) => s.inner.writable().await,
            Self::Utp(s) => s.writable().await,
        }
    }
    pub(crate) async fn write_all(&mut self, b: &[u8]) -> io::Result<()> {
        match self {
            Self::Tcp(s) => s.write_all(b).await,
            Self::Utp(s) => s.write_all(b).await,
        }
    }
    pub(crate) fn try_write(&self, b: &[u8]) -> io::Result<usize> {
        match self {
            Self::Tcp(s) => s.inner.try_write(b).inspect(|&n| s.record_write(n)),
            Self::Utp(s) => s.try_write(&[], b),
        }
    }
    pub(crate) fn pair(&self, header: &[u8], data: &[u8]) -> io::Result<usize> {
        match self {
            Self::Tcp(s) => s
                .inner
                .try_write_vectored(&[IoSlice::new(header), IoSlice::new(data)])
                .inspect(|&n| s.record_write(n)),
            Self::Utp(s) => s.try_write(header, data),
        }
    }
}
