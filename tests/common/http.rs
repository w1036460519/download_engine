//! 仅允许回环请求，直接检查 HTTP 请求行和各字段。
use crate::common::TIME;
use download_kernel::http::Config as HttpConfig;
use std::{net::SocketAddr, sync::Arc};
use tokio::{
    io::{AsyncRead, AsyncReadExt, AsyncWrite, AsyncWriteExt},
    net::TcpListener,
};

pub(crate) fn config() -> HttpConfig {
    HttpConfig {
        block_size: 4.try_into().unwrap(),
        max_redirects: 4,
        idle_timeout: TIME,
        policy: Arc::new(|url, addr| {
            matches!(url.host_str(), Some("127.0.0.1" | "localhost"))
                && addr.is_none_or(|a| a.ip().is_loopback())
        }),
    }
}

pub(crate) async fn listen() -> (TcpListener, SocketAddr) {
    let l = TcpListener::bind("127.0.0.1:0").await.unwrap();
    let a = l.local_addr().unwrap();
    (l, a)
}
pub(crate) async fn exchange<S: AsyncRead + AsyncWrite + Unpin>(
    mut stream: S,
    reply: &str,
) -> String {
    let mut data = Vec::new();
    while !data.ends_with(b"\r\n\r\n") {
        assert!(data.len() < 32768);
        data.push(stream.read_u8().await.unwrap());
    }
    stream.write_all(reply.as_bytes()).await.unwrap();
    stream.flush().await.unwrap();
    String::from_utf8(data).unwrap()
}
