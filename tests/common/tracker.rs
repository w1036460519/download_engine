//! 独立回环 Tracker，供 BT 及三协议应用联测复用。
use super::OUR;
use crate::{
    common::TIME,
    encoding::{bytes, dict, int},
};
use download_kernel::bt::{Torrent, tracker::Settings};
use std::{net::SocketAddr, sync::Arc};
use tokio::{
    io::{AsyncRead, AsyncReadExt, AsyncWrite, AsyncWriteExt},
    net::TcpListener,
    time::timeout,
};

pub(crate) fn settings() -> Settings {
    Settings {
        peer_id: OUR,
        port: 6881.try_into().unwrap(),
        tracker: Arc::new(|url, addr| {
            url.host_str() == Some("127.0.0.1") && addr.is_none_or(|a| a.ip().is_loopback())
        }),
        peer: Arc::new(|a| a.ip().is_loopback()),
    }
}

pub(crate) async fn server() -> TcpListener {
    TcpListener::bind("127.0.0.1:0").await.unwrap()
}
pub(crate) fn endpoint(l: &TcpListener) -> String {
    format!("http://{}/announce?pass=one%2Btwo", l.local_addr().unwrap())
}
pub(crate) fn metainfo_with_trackers(urls: &[String], private: bool, mut raw: Vec<u8>) -> Torrent {
    if private {
        raw.truncate(raw.len() - 2);
        raw.extend(b"7:privatei1eee");
    }
    let mut groups = vec![b'l'];
    for url in urls {
        groups.push(b'l');
        groups.extend(bytes(url.as_bytes()));
        groups.push(b'e');
    }
    groups.push(b'e');
    let wrapped = dict(&[
        (b"announce", bytes(b"http://127.0.0.1:1/ignored")),
        (b"announce-list", groups),
        (b"info", raw[7..raw.len() - 1].to_vec()),
    ]);
    Torrent::parse(&wrapped).unwrap()
}
pub(crate) async fn head(s: &mut (impl AsyncRead + Unpin)) -> String {
    let mut data = Vec::new();
    while !data.ends_with(b"\r\n\r\n") {
        data.push(s.read_u8().await.unwrap());
        assert!(data.len() < 8192);
    }
    String::from_utf8(data).unwrap()
}
pub(crate) async fn write_reply(s: &mut (impl AsyncWrite + Unpin), body: &[u8]) {
    s.write_all(format!("HTTP/1.1 200 OK\r\nContent-Length: {}\r\n\r\n", body.len()).as_bytes())
        .await
        .unwrap();
    s.write_all(body).await.unwrap();
    s.flush().await.unwrap();
}
pub(crate) async fn reply(l: &TcpListener, body: &[u8]) -> String {
    timeout(TIME, async {
        let (mut s, _) = l.accept().await.unwrap();
        let request = head(&mut s).await;
        write_reply(&mut s, body).await;
        request
    })
    .await
    .unwrap()
}
pub(crate) fn compact(address: SocketAddr) -> Vec<u8> {
    let std::net::IpAddr::V4(ip) = address.ip() else {
        panic!()
    };
    [ip.octets().as_slice(), &address.port().to_be_bytes()].concat()
}
pub(crate) fn response(peers: &[u8]) -> Vec<u8> {
    dict(&[
        (b"interval", int(1)),
        (b"peers", bytes(peers)),
        (b"tracker id", bytes(b"A+&")),
    ])
}
