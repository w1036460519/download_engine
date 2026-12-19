//! 独立构造 ED2K 测试报文，供单协议和三协议回环测试共用。
use download_kernel::{
    ed2k::{Config, Ed2kError, PART_SIZE, Task},
    transfer::DiskId,
};
use md4::{Digest, Md4};
use std::time::Duration;
use tokio::{
    io::{AsyncReadExt, AsyncWriteExt},
    net::{TcpListener, TcpStream},
    task::JoinHandle,
    time::{Instant, timeout},
};

pub(crate) type Hash = [u8; 16];
pub(crate) type Job = JoinHandle<Result<(), Ed2kError>>;
pub(crate) const TIME: Duration = Duration::from_secs(30);
pub(crate) const PART: usize = PART_SIZE as usize;
pub(crate) const BASE: u8 = 0xe3;
pub(crate) const EXT: u8 = 0xc5;

pub(crate) fn digest(v: &[u8]) -> Hash {
    Md4::digest(v).into()
}
pub(crate) fn url(size: u64, root: Hash) -> String {
    format!("ed2k://|file|file.bin|{size}|{}|/", hex::encode(root))
}
pub(crate) fn config() -> Config {
    Config {
        user_hash: [1; 16],
        expected_user: Some([2; 16]),
        port: 4662.try_into().unwrap(),
        idle_timeout: TIME,
        disk: DiskId(1),
        crypt: Default::default(),
        compression: true,
    }
}

pub(crate) fn packet(tag: u8, op: u8, bytes: &[u8]) -> Vec<u8> {
    let mut out = vec![tag];
    out.extend((bytes.len() as u32 + 1).to_le_bytes());
    out.push(op);
    out.extend(bytes);
    out
}
pub(crate) async fn read(s: &mut TcpStream) -> (u8, u8, Vec<u8>) {
    timeout(TIME, async {
        let p = s.read_u8().await.unwrap();
        let n = s.read_u32_le().await.unwrap();
        assert!((1..=1024 * 1024).contains(&n));
        let code = s.read_u8().await.unwrap();
        let mut data = vec![0; n as usize - 1];
        s.read_exact(&mut data).await.unwrap();
        (p, code, data)
    })
    .await
    .unwrap()
}
pub(crate) fn hello(answer: bool) -> Vec<u8> {
    hello_extended(answer, 0, [2; 16])
}
pub(crate) fn hello_extended(answer: bool, extended: u8, user: Hash) -> Vec<u8> {
    let mut out = Vec::new();
    if !answer {
        out.push(16);
    }
    out.extend(user);
    out.extend([0, 0, 0, 0, 0x36, 0x12]);
    out.extend(3u32.to_le_bytes());
    let capabilities = (1u32 << 20) | (u32::from(extended) << 8);
    for (key, n) in [(0xfa, capabilities), (0xfb, 1 << 10), (0xfe, 16)] {
        out.extend([3, 1, 0, key]);
        out.extend(n.to_le_bytes());
    }
    out.extend([0; 6]);
    packet(BASE, if answer { 0x4c } else { 1 }, &out)
}
pub(crate) async fn dial(t: &Task) -> (TcpStream, Job) {
    dial_with(t, config()).await
}
pub(crate) async fn dial_with(t: &Task, settings: Config) -> (TcpStream, Job) {
    dial_extended(t, settings, 0).await
}
pub(crate) async fn dial_extended(t: &Task, settings: Config, extended: u8) -> (TcpStream, Job) {
    let l = TcpListener::bind("127.0.0.1:0").await.unwrap();
    let addr = l.local_addr().unwrap();
    let task = t.clone();
    let job =
        tokio::spawn(async move { task.connect(addr, settings, Instant::now() + TIME).await });
    let (mut s, _) = timeout(TIME, l.accept()).await.unwrap().unwrap();
    s.set_nodelay(true).unwrap();
    let (p, op, body) = read(&mut s).await;
    assert_eq!((p, op), (BASE, 1));
    assert_eq!(body[0], 16);
    assert_eq!(body[1..17], [1; 16]);
    for chunk in hello_extended(true, extended, [2; 16]).chunks(3) {
        s.write_all(chunk).await.unwrap();
    }
    (s, job)
}

pub(crate) async fn inbound_with(t: &Task, settings: Config) -> (TcpStream, Job) {
    let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
    inbound_on(t, settings, &listener).await
}

pub(crate) async fn inbound_on(
    t: &Task,
    settings: Config,
    listener: &TcpListener,
) -> (TcpStream, Job) {
    let mut s = TcpStream::connect(listener.local_addr().unwrap())
        .await
        .unwrap();
    s.set_nodelay(true).unwrap();
    let (stream, _) = listener.accept().await.unwrap();
    let task = t.clone();
    let job =
        tokio::spawn(async move { task.accept(stream, settings, Instant::now() + TIME).await });
    let reply = match settings.expected_user {
        Some(user) => hello_extended(false, 0, user),
        None => hello(false),
    };
    s.write_all(&reply).await.unwrap();
    let (p, op, data) = read(&mut s).await;
    assert_eq!((p, op), (BASE, 0x4c));
    assert_eq!(data[..16], [1; 16]);
    (s, job)
}
pub(crate) async fn identify(s: &mut TcpStream, root: Hash) {
    assert_eq!(read(s).await, (BASE, 0x58, root.to_vec()));
    send_name(s, root).await;
}
pub(crate) async fn send_name(s: &mut TcpStream, root: Hash) {
    let mut name = root.to_vec();
    name.extend([1, 0, b'x']);
    s.write_all(&packet(BASE, 0x59, &name)).await.unwrap();
}

pub(crate) fn ranges(root: Hash, start: u32, end: u32) -> Vec<u8> {
    let mut out = root.to_vec();
    for x in [start, 0, 0, end, 0, 0] {
        out.extend(x.to_le_bytes());
    }
    out
}
pub(crate) fn response(root: Hash, start: u32, bytes: &[u8]) -> Vec<u8> {
    let mut out = root.to_vec();
    out.extend(start.to_le_bytes());
    out.extend((start + bytes.len() as u32).to_le_bytes());
    out.extend(bytes);
    packet(BASE, 0x46, &out)
}
