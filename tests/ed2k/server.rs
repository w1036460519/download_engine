//! 回环 Server 独立拼帧。只读取客户端公开状态，登录、重拨和撤销都经过实际 TCP。
#[path = "server/callback.rs"]
mod callback;
#[path = "server/discovery.rs"]
mod discovery;
#[path = "server/extended.rs"]
mod extended;
#[path = "server/management.rs"]
mod management;
#[path = "server/obfuscation.rs"]
mod obfuscation;
#[path = "server/publishing.rs"]
mod publishing;
#[path = "server/runtime.rs"]
mod scheduling;
#[path = "server/timing.rs"]
mod timing;
use super::*;
use download_kernel::ed2k::server::{Client, Session, Settings, State, Statistics};
use std::{
    net::{SocketAddr, SocketAddrV4},
    sync::Arc,
};
use tokio::time;

async fn listen() -> TcpListener {
    TcpListener::bind("127.0.0.1:0").await.unwrap()
}
fn address(listener: &TcpListener) -> SocketAddrV4 {
    let SocketAddr::V4(a) = listener.local_addr().unwrap() else {
        unreachable!()
    };
    a
}
fn settings(listener: &TcpListener) -> Settings {
    Settings {
        user_hash: config().user_hash,
        port: config().port,
        servers: vec![address(listener)],
        allow: Arc::new(|a| a.ip().is_loopback()),
        keep_alive: None,
    }
}
async fn login(listener: &TcpListener) -> TcpStream {
    login_at(listener, 4662).await
}

async fn login_at(listener: &TcpListener, port: u16) -> TcpStream {
    let (mut s, _) = timeout(common::TIME, listener.accept())
        .await
        .unwrap()
        .unwrap();
    let mut expected = vec![1; 16];
    expected.extend([0; 4]);
    expected.extend(port.to_le_bytes());
    expected.extend(3_u32.to_le_bytes());
    expected.extend([2, 1, 0, 1, 15, 0]);
    expected.extend(b"Download Kernel");
    expected.extend([3, 1, 0, 0x11, 0x3c, 0, 0, 0]);
    expected.extend([3, 1, 0, 0x20, 0x11, 3, 0, 0]);
    assert_eq!(read(&mut s).await, (BASE, 1, expected));
    s
}

async fn wait(client: &Client, check: impl Fn(&State) -> bool) -> State {
    let mut state = client.subscribe();
    timeout(common::TIME, async {
        loop {
            let value = state.next().await.expect("驱动意外退出");
            if check(&value) {
                return value;
            }
        }
    })
    .await
    .unwrap_or_else(|_| panic!("未进入预期状态，当前为 {:?}", client.snapshot()))
}
async fn online(client: &Client) -> Session {
    let State::Online(s) = wait(client, |s| matches!(s, State::Online(_))).await else {
        unreachable!()
    };
    s
}
async fn accept(listener: &TcpListener, client: &Client) -> (TcpStream, Session) {
    let mut s = login(listener).await;
    s.write_all(&packet(BASE, 0x40, &42_u32.to_le_bytes()))
        .await
        .unwrap();
    (s, online(client).await)
}
async fn command(f: &Fixture, command: Command) {
    timeout(common::TIME, f.h.submit(command).await.unwrap().wait())
        .await
        .unwrap()
        .unwrap();
}
// 拒绝前导或撤销半帧时套接字可能还有未读数据。只接受无应答的正常关闭或复位。
async fn rejected(s: &mut TcpStream) {
    match timeout(common::TIME, s.read(&mut [0])).await.unwrap() {
        Ok(0) => (),
        Err(e) if e.kind() == io::ErrorKind::ConnectionReset => (),
        result => panic!("拒绝连接时收到意外结果 {result:?}"),
    }
}

async fn eof(s: &mut TcpStream) {
    assert_eq!(
        timeout(common::TIME, s.read(&mut [0]))
            .await
            .unwrap()
            .unwrap(),
        0
    );
}

#[tokio::test]
async fn login_empty_welcome_packed_status_and_id_changes_share_one_control_budget() {
    let f = Fixture::new().await;
    let l = listen().await;
    let c = Client::start(&f.h, settings(&l)).await.unwrap();
    let mut s = login(&l).await;
    assert_eq!(c.snapshot(), State::LoggingIn(address(&l)));
    let net = f.h.network().usage();
    assert!(net.ed2k_server);
    assert_eq!((net.connected, net.dialing, net.streams), (0, 1, 0));
    let mut bytes = packet(BASE, 0x38, &[0, 0]);
    // 独立 zlib 流，解压为两个小端整数 7 和 33。
    bytes.extend(packet(
        0xd4,
        0x34,
        &hex::decode("789c636760605004620000c40029").unwrap(),
    ));
    bytes.extend(packet(BASE, 0x40, &0x00ff_ffff_u32.to_le_bytes()));
    for part in bytes.chunks(3) {
        s.write_all(part).await.unwrap();
    }
    let low = online(&c).await;
    assert!(low.low_id());
    assert_eq!(
        low.statistics,
        Some(Statistics {
            users: 7,
            files: 33
        })
    );
    let mut extension = vec![0, 0, 0, 1, 0x11, 1, 0, 0];
    extension.extend([0xff; 16]);
    let mut more = packet(BASE, 0x38, &[0, 0]);
    more.extend(packet(BASE, 5, &[]));
    more.extend(packet(BASE, 0x40, &extension));
    s.write_all(&more).await.unwrap();
    let State::Online(high) = wait(&c, |s| matches!(s, State::Online(v) if !v.low_id())).await
    else {
        unreachable!()
    };
    assert_eq!(high.id.get(), 1 << 24);
    assert_eq!(high.flags, 0x111);
    assert_eq!(high.server, address(&l));
    assert_eq!(
        (high.generation, high.since, high.statistics),
        (low.generation, low.since, low.statistics)
    );
    let net = f.h.network().usage();
    assert_eq!(
        (net.connected, net.dialing, net.streams, net.recent_dials),
        (1, 0, 0, 1)
    );
    let bw = f.h.bandwidth();
    assert_eq!(
        bw.control_usage(Down).bytes.transferred,
        (bytes.len() + more.len()) as u128
    );
    assert_eq!(bw.control_usage(Down).messages.transferred, 6);
    assert_eq!(bw.control_usage(Upload).bytes.transferred, 69);
    assert_eq!(bw.usage(Scope::Combined).transferred, 0);
    c.shutdown().await;
    eof(&mut s).await;
    f.close().await;
}

#[tokio::test]
async fn zero_id_fails_over_without_waiting_or_following_server_supplied_addresses() {
    let f = Fixture::new().await;
    let (a, b, other) = (listen().await, listen().await, listen().await);
    let mut cfg = settings(&a);
    cfg.servers.extend([address(&a), address(&b)]);
    let checked = Arc::new(std::sync::Mutex::new(Vec::new()));
    let seen = checked.clone();
    cfg.allow = Arc::new(move |addr| {
        seen.lock().unwrap().push(addr);
        true
    });
    let c = Client::start(&f.h, cfg).await.unwrap();
    let mut s = login(&a).await;
    let mut target = vec![127, 0, 0, 1];
    target.extend(address(&other).port().to_le_bytes());
    let mut bytes = packet(BASE, 0x32, &[&[1][..], &target].concat());
    bytes.extend(packet(BASE, 0x35, &target));
    let hint = b"[emDynIP: localhost]";
    bytes.extend(packet(
        BASE,
        0x38,
        &[&[hint.len() as u8, 0][..], hint].concat(),
    ));
    bytes.extend(packet(BASE, 0x34, &[1; 8]));
    bytes.extend(packet(BASE, 0x40, &[0; 4]));
    s.write_all(&bytes).await.unwrap();
    eof(&mut s).await;
    let (_s, session) = accept(&b, &c).await;
    assert_eq!(session.server, address(&b));
    assert_eq!(session.statistics, None);
    assert_eq!(*checked.lock().unwrap(), [address(&a), address(&b)]);
    assert_eq!(f.h.network().usage().recent_dials, 2);
    assert!(
        timeout(Duration::from_millis(30), other.accept())
            .await
            .is_err()
    );
    c.shutdown().await;
    f.close().await;
}

#[tokio::test]
async fn malformed_login_and_bounded_decompression_close_before_retry() {
    let f = Fixture::new().await;
    let l = listen().await;
    let excess = hex::decode("789cedc101010000008220ffafae2140010000000000000000000000000000000000000000000000000000000000000000000000000000000000000000000000000000000000000000000000000000c00d00100001").unwrap();
    for (bad, reason) in [
        (packet(BASE, 0x40, &[0; 4]), Ed2kError::ServerRejected),
        (packet(BASE, 5, &[]), Ed2kError::ServerRejected),
        (packet(BASE, 0x40, &[1; 3]), Ed2kError::Wire),
        (packet(BASE, 0x38, &[1, 0]), Ed2kError::Wire),
        (packet(BASE, 0x34, &[0; 7]), Ed2kError::Wire),
        (vec![BASE, 0, 0, 0, 0], Ed2kError::Wire),
        (vec![BASE, 2, 0, 1, 0], Ed2kError::Wire),
        (packet(0xd4, 0x34, &excess), Ed2kError::Compression),
        (
            packet(
                0xd4,
                0x34,
                &hex::decode("789c636760605004620000c4002900").unwrap(),
            ),
            Ed2kError::Compression,
        ),
    ] {
        let c = Client::start(&f.h, settings(&l)).await.unwrap();
        let mut s = login(&l).await;
        s.write_all(&bad).await.unwrap();
        let state = wait(&c, |s| matches!(s, State::Waiting { .. })).await;
        assert!(
            matches!(state, State::Waiting { reason: e, .. } if e == reason),
            "{state:?}"
        );
        assert!(!f.h.network().usage().ed2k_server);
        c.shutdown().await;
    }
    f.close().await;
}

async fn elapse(seconds: u64) {
    time::pause();
    time::advance(Duration::from_secs(seconds)).await;
    tokio::task::yield_now().await;
    time::resume();
}

use download_kernel::ed2k::server::{Endpoint, PeerPolicy, Publication, Report, Tracking};

fn local() -> PeerPolicy {
    Arc::new(|a| a.ip().is_loopback())
}

async fn authorized(l: &TcpListener, c: &Client, flags: u32) -> TcpStream {
    let mut s = login(l).await;
    let mut assigned = 42u32.to_le_bytes().to_vec();
    assigned.extend(flags.to_le_bytes());
    s.write_all(&packet(BASE, 0x40, &assigned)).await.unwrap();
    assert_eq!(online(c).await.flags, flags);
    s
}

async fn report(t: &Tracking, matches: impl Fn(&Report) -> bool) -> Report {
    timeout(common::TIME, async {
        loop {
            let r = t.report().unwrap();
            if matches(&r) {
                return r;
            }
            tokio::task::yield_now().await;
        }
    })
    .await
    .unwrap()
}

async fn quiet(s: &mut TcpStream) {
    assert!(
        timeout(Duration::from_millis(30), s.read(&mut [0]))
            .await
            .is_err()
    );
}

async fn query(s: &mut TcpStream, hash: Hash, size: u32) {
    let mut body = hash.to_vec();
    body.extend(size.to_le_bytes());
    assert_eq!(read(s).await, (BASE, 0x19, body));
}

fn found(hash: Hash, items: &[([u8; 4], u16)]) -> Vec<u8> {
    let mut b = hash.to_vec();
    b.push(items.len() as u8);
    for (ip, port) in items {
        b.extend(ip);
        b.extend(port.to_le_bytes());
    }
    packet(BASE, 0x42, &b)
}
