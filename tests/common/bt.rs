//! 独立构造 BT v1 测试报文，供单协议和三协议回环测试共用。
use crate::common::TIME;
use download_kernel::{
    bt::{BtError, Config, Task},
    transfer::DiskId,
};
use sha1::{Digest, Sha1};
use tokio::{
    io::{AsyncReadExt, AsyncWriteExt},
    net::{TcpListener, TcpStream},
    task::JoinHandle,
    time::{Instant, timeout},
};

pub(crate) const OUR: [u8; 20] = [1; 20];
pub(crate) const THEIR: [u8; 20] = [2; 20];
pub(crate) fn config() -> Config {
    Config {
        peer_id: OUR,
        expected_peer: Some(THEIR),
        disk: DiskId(1),
        idle_timeout: TIME,
        encryption: Default::default(),
    }
}

pub(crate) fn metainfo(fields: &str, content: &[u8], size: usize) -> Vec<u8> {
    let mut bytes = format!(
        "d4:infod{fields}4:name1:x12:piece lengthi{size}e6:pieces{}:",
        content.len().div_ceil(size) * 20
    )
    .into_bytes();
    for part in content.chunks(size) {
        bytes.extend(Sha1::digest(part));
    }
    bytes.extend(b"ee");
    bytes
}
pub(crate) fn single(data: &[u8], size: usize) -> Vec<u8> {
    metainfo(&format!("6:lengthi{}e", data.len()), data, size)
}

pub(crate) fn handshake(hash: [u8; 20], id: [u8; 20]) -> Vec<u8> {
    let mut bytes = b"\x13BitTorrent protocol".to_vec();
    bytes.extend([0; 8]);
    bytes.extend(hash);
    bytes.extend(id);
    bytes
}
pub(crate) fn advertised(hash: [u8; 20], id: [u8; 20]) -> Vec<u8> {
    let mut hello = extended(hash, id);
    hello[27] |= 4;
    hello
}
pub(crate) fn extended(hash: [u8; 20], id: [u8; 20]) -> Vec<u8> {
    let mut hello = handshake(hash, id);
    hello[25] |= 0x10;
    hello
}
pub(crate) type Job = JoinHandle<Result<(), BtError>>;
pub(crate) async fn outbound(task: &Task) -> (TcpStream, Job) {
    outbound_with(task, config()).await
}
pub(crate) async fn outbound_with(task: &Task, settings: Config) -> (TcpStream, Job) {
    let l = TcpListener::bind("127.0.0.1:0").await.unwrap();
    let addr = l.local_addr().unwrap();
    let t = task.clone();
    let mut job =
        tokio::spawn(async move { t.connect(addr, settings, Instant::now() + TIME).await });
    // 拨号可能在建立 TCP 连接前就被拒绝，直接报告原因，避免只看到 accept 超时。
    let (mut s, _) = tokio::select! {
        result = &mut job => panic!("BT 拨号提前结束 task={:?} addr={addr} result={result:?}", task.id()),
        accepted = l.accept() => accepted.expect("接受 BT 回环连接"),
        _ = tokio::time::sleep(TIME) => panic!("等待 BT 回环连接超时 task={:?} addr={addr}", task.id()),
    };
    s.set_nodelay(true).unwrap();
    let mut raw = [0; 68];
    timeout(TIME, s.read_exact(&mut raw))
        .await
        .unwrap()
        .unwrap();
    let hash = task.torrent().info_hash();
    assert_eq!(&raw[..], advertised(hash, OUR));
    let reply = handshake(hash, THEIR);
    for part in reply.chunks(5) {
        s.write_all(part).await.unwrap();
    }
    (s, job)
}
pub(crate) async fn send(s: &mut TcpStream, data: &[u8]) {
    s.write_u32(data.len() as u32).await.unwrap();
    s.write_all(data).await.unwrap();
}
pub(crate) async fn read(s: &mut TcpStream) -> Vec<u8> {
    timeout(TIME, async {
        let n = s.read_u32().await.unwrap();
        // v2 的 512 个基础摘要和最高 31 层证明可以比一个正文块稍长。
        assert!(n <= 49 + 32 * (512 + 31));
        let mut buf = vec![0; n as usize];
        s.read_exact(&mut buf).await.unwrap();
        buf
    })
    .await
    .unwrap()
}
pub(crate) fn request(kind: u8, index: u32, offset: u32, n: u32) -> Vec<u8> {
    let mut v = vec![kind];
    for x in [index, offset, n] {
        v.extend(x.to_be_bytes());
    }
    v
}
pub(crate) fn piece(index: u32, offset: u32, data: &[u8]) -> Vec<u8> {
    let mut v = vec![7];
    v.extend(index.to_be_bytes());
    v.extend(offset.to_be_bytes());
    v.extend(data);
    v
}
pub(crate) async fn start(s: &mut TcpStream, remote: u8, local: u8) {
    assert_eq!(read(s).await, [5, local]);
    send(s, &[5, remote]).await;
    assert_eq!(read(s).await, [2]);
    send(s, &[1]).await;
}
