//! 用独立拼装的扩展握手和 TCP 数据帧检查双向 PEX，测试不使用 Tracker 或 DHT。
use super::*;
use crate::encoding::{bytes, dict, int};
use download_kernel::{
    Error, Limit,
    bt::{
        Peer,
        pex::{Session, Settings},
    },
};
use std::{
    net::SocketAddr,
    sync::{
        Arc,
        atomic::{AtomicBool, Ordering},
    },
};

pub(super) fn settings() -> Settings {
    Settings {
        peer_id: OUR,
        port: Some(6881.try_into().unwrap()),
        peer: Arc::new(|a| a.ip().is_loopback()),
        forward: Arc::new(|_, _| false),
    }
}
fn end() -> Instant {
    Instant::now() + Duration::from_secs(300)
}
fn cfg(id: [u8; 20]) -> Config {
    Config {
        expected_peer: Some(id),
        idle_timeout: Duration::from_secs(240),
        ..config()
    }
}
async fn jump(secs: u64) {
    tokio::time::pause();
    tokio::time::advance(Duration::from_secs(secs)).await;
    tokio::time::resume();
}
fn ext(id: u8, data: Vec<u8>) -> Vec<u8> {
    [vec![20, id], data].concat()
}
fn negotiate(id: u8) -> Vec<u8> {
    ext(
        0,
        dict(&[(
            b"m",
            dict(&[(b"ut_metadata", int(15)), (b"ut_pex", int(id as usize))]),
        )]),
    )
}
fn update(id: u8, key: &[u8], address: SocketAddr) -> Vec<u8> {
    ext(id, dict(&[(key, bytes(&tracker::compact(address)))]))
}
pub(super) async fn report(socket: &mut TcpStream, address: SocketAddr) {
    send(socket, &negotiate(9)).await;
    send(socket, &update(2, b"added", address)).await;
    barrier(socket).await;
}
pub(super) async fn introduce(task: &Task, address: SocketAddr) -> (TcpStream, Job) {
    let (mut socket, job) = dial(task, [3; 20], true).await;
    report(&mut socket, address).await;
    (socket, job)
}

async fn dial(task: &Task, id: [u8; 20], enabled: bool) -> (TcpStream, Job) {
    dial_with(task, id, enabled).await
}
async fn dial_with(task: &Task, id: [u8; 20], enabled: bool) -> (TcpStream, Job) {
    let l = tracker::server().await;
    let addr = l.local_addr().unwrap();
    let t = task.clone();
    let job = tokio::spawn(async move { t.connect(addr, cfg(id), end()).await });
    let (mut s, _) = timeout(TIME, l.accept()).await.unwrap().unwrap();
    s.set_nodelay(true).unwrap();
    let mut hello = [0; 68];
    timeout(TIME, s.read_exact(&mut hello))
        .await
        .unwrap()
        .unwrap();
    let hash = task.torrent().info_hash();
    assert_eq!(hello.as_slice(), advertised(hash, OUR));
    s.write_all(&extended(hash, id)).await.unwrap();
    let reply = read(&mut s).await;
    assert_eq!(reply[..2], [20, 0]);
    assert_eq!(reply.windows(11).any(|w| w == b"6:ut_pexi2e"), enabled);
    assert_eq!(reply.windows(9).any(|w| w == b"1:pi6881e"), enabled);
    assert_eq!(read(&mut s).await, [5, 0]);
    (s, job)
}
async fn quiet(s: &mut TcpStream) {
    assert!(
        timeout(Duration::from_millis(50), s.read_u8())
            .await
            .is_err()
    );
}
async fn candidates(session: &mut Session, n: usize) -> Vec<Peer> {
    let until = Instant::now() + TIME;
    loop {
        let peers = session.next(until).await.unwrap();
        if peers.len() == n {
            return peers;
        }
    }
}
async fn barrier(s: &mut TcpStream) {
    send(
        s,
        &ext(1, dict(&[(b"msg_type", int(0)), (b"piece", int(0))])),
    )
    .await;
    assert_eq!(
        read(s).await,
        ext(15, dict(&[(b"msg_type", int(2)), (b"piece", int(0))]))
    );
}
async fn command(f: &Fixture, cmd: Command) {
    timeout(TIME, f.h.submit(cmd).await.unwrap().wait())
        .await
        .unwrap()
        .unwrap();
}

#[tokio::test]
async fn opt_in_private_and_stale_sessions_are_isolated() {
    let f = Fixture::new().await;
    let mut meta = single(b"abc", 3);
    meta.truncate(meta.len() - 2);
    meta.extend(b"7:privatei1eee");
    let private = Torrent::parse(&meta)
        .unwrap()
        .add(&f.h, vec![f.selected("private", 3)], false)
        .await
        .unwrap();
    assert!(matches!(
        Session::new(&private, settings()).await,
        Err(BtError::Private)
    ));
    let task = f.task(b"data", 4).await;
    let (s, job) = dial(&task, THEIR, false).await;
    drop(s);
    job.await.unwrap().unwrap();
    let session = Session::new(&task, settings()).await.unwrap();
    assert!(matches!(
        Session::new(&task, settings()).await,
        Err(BtError::Kernel(Error::Conflict))
    ));
    f.h.network().network_changed().unwrap();
    assert!(session.peers().is_err());
    let replacement = Session::new(&task, settings()).await.unwrap();
    drop(session);
    let (s, job) = dial(&task, THEIR, true).await;
    drop(replacement);
    drop(s);
    job.await.unwrap().unwrap();
    f.close().await;
}

#[tokio::test]
async fn only_live_approved_connections_are_forwarded_and_withdrawn_once_per_minute() {
    let f = Fixture::new().await;
    let task = f.task(b"data", 4).await;
    let mut set = settings();
    let allowed = Arc::new(AtomicBool::new(false));
    let toggle = allowed.clone();
    set.forward = Arc::new(move |_, _| toggle.load(Ordering::Acquire));
    let _session = Session::new(&task, set).await.unwrap();
    let (mut first, a) = dial(&task, THEIR, true).await;
    let (mut second, b) = dial(&task, [3; 20], true).await;
    let target = second.local_addr().unwrap();
    send(&mut first, &negotiate(19)).await;
    send(
        &mut first,
        &update(2, b"added", ([127, 0, 0, 1], 6100).into()),
    )
    .await;
    barrier(&mut first).await;
    quiet(&mut first).await;
    allowed.store(true, Ordering::Release);
    send(
        &mut first,
        &ext(0, dict(&[(b"m", dict(&[(b"ut_pex", int(12))]))])),
    )
    .await;
    let expected = ext(
        12,
        dict(&[
            (b"added", bytes(&tracker::compact(target))),
            (b"added.f", bytes(&[16])),
        ]),
    );
    assert_eq!(read(&mut first).await, expected);
    send(
        &mut first,
        &ext(0, dict(&[(b"m", dict(&[(b"ut_metadata", int(15))]))])),
    )
    .await;
    second.shutdown().await.unwrap();
    b.await.unwrap().unwrap();
    jump(52).await;
    quiet(&mut first).await;
    jump(10).await;
    assert_eq!(read(&mut first).await, update(12, b"dropped", target));
    jump(61).await;
    quiet(&mut first).await;
    drop(first);
    a.await.unwrap().unwrap();
    f.close().await;
}

#[tokio::test]
async fn inbound_filters_dual_stack_flags_and_hot_policy_then_revokes_on_disable() {
    let handshakes = crate::observe_handshakes();
    let f = Fixture::new().await;
    let task = f.task(b"data", 4).await;
    let allowed = Arc::new(AtomicBool::new(true));
    let gate = allowed.clone();
    let mut set = settings();
    set.peer = Arc::new(move |addr| addr.ip().is_loopback() && gate.load(Ordering::Acquire));
    let mut session = Session::new(&task, set).await.unwrap();
    let (mut s, job) = dial(&task, THEIR, true).await;
    send(&mut s, &negotiate(9)).await;
    let v4: SocketAddr = ([127, 0, 0, 1], 6001).into();
    let v6: SocketAddr = "[::1]:6002".parse().unwrap();
    let addresses = [
        v4,
        ([127, 0, 0, 1], 6881).into(),
        ([127, 0, 0, 1], 0).into(),
        ([192, 0, 2, 1], 6800).into(),
        s.local_addr().unwrap(),
    ];
    let payload = addresses
        .into_iter()
        .flat_map(tracker::compact)
        .collect::<Vec<_>>();
    let mut ipv6 = std::net::Ipv6Addr::LOCALHOST.octets().to_vec();
    ipv6.extend(v6.port().to_be_bytes());
    send(
        &mut s,
        &ext(
            2,
            dict(&[
                (b"added", bytes(&payload)),
                (b"added.f", bytes(&[255; 5])),
                (b"added6", bytes(&ipv6)),
            ]),
        ),
    )
    .await;
    let peers = candidates(&mut session, 2).await;
    assert_eq!(
        peers.iter().map(Peer::address).collect::<Vec<_>>(),
        vec![v4, v6]
    );
    assert_eq!(f.h.active().await.unwrap().downloads, 0);
    assert_eq!(f.h.snapshot(task.id()).await.unwrap().task.shareable, 0);
    allowed.store(false, Ordering::Release);
    assert!(session.peers().unwrap().is_empty());
    assert_eq!(
        peers[0].connect(config(), end()).await,
        Err(BtError::Network(
            download_kernel::network::NetworkError::Policy
        ))
    );
    allowed.store(true, Ordering::Release);
    send(&mut s, &negotiate(0)).await;
    barrier(&mut s).await;
    assert!(session.peers().unwrap().is_empty());
    assert_eq!(
        peers[0].connect(config(), end()).await,
        Err(BtError::Cancelled)
    );
    assert_eq!(handshakes("Plain").1, 1);
    drop(s);
    job.await.unwrap().unwrap();
    f.close().await;
}

#[tokio::test]
async fn one_reporter_cannot_revoke_another_and_last_drop_cancels_inflight_handshake() {
    let f = Fixture::new().await;
    let task = f.task(b"data", 4).await;
    let mut session = Session::new(&task, settings()).await.unwrap();
    let (mut a, ja) = dial(&task, THEIR, true).await;
    let (mut b, jb) = dial(&task, [3; 20], true).await;
    let l = tracker::server().await;
    let target = l.local_addr().unwrap();
    for s in [&mut a, &mut b] {
        send(s, &negotiate(9)).await;
        send(s, &update(2, b"added", target)).await;
        barrier(s).await;
    }
    let mut peers = candidates(&mut session, 1).await;
    let candidate = peers.pop().unwrap();
    drop(a);
    ja.await.unwrap().unwrap();
    assert_eq!(session.peers().unwrap().len(), 1);
    let job = tokio::spawn(async move { candidate.connect(cfg([4; 20]), end()).await });
    let (mut opened, _) = timeout(TIME, l.accept()).await.unwrap().unwrap();
    opened.read_exact(&mut [0; 68]).await.unwrap();
    send(&mut b, &negotiate(0)).await;
    barrier(&mut b).await;
    assert_eq!(
        timeout(TIME, job).await.unwrap().unwrap(),
        Err(BtError::Cancelled)
    );
    assert!(session.peers().unwrap().is_empty());
    drop(b);
    jb.await.unwrap().unwrap();
    f.close().await;
}

#[tokio::test]
async fn pause_revokes_introductions_and_resume_accepts_new_connections_only() {
    let f = Fixture::new().await;
    let task = f.task(b"data", 4).await;
    let mut session = Session::new(&task, settings()).await.unwrap();
    let (mut s, job) = dial(&task, THEIR, true).await;
    let address = ([127, 0, 0, 1], 6500).into();
    send(&mut s, &negotiate(8)).await;
    send(&mut s, &update(2, b"added", address)).await;
    let peer = candidates(&mut session, 1).await.pop().unwrap();
    command(&f, Command::Pause(Target::Task(task.id()))).await;
    assert_eq!(job.await.unwrap(), Err(BtError::Cancelled));
    assert!(session.peers().unwrap().is_empty());
    command(&f, Command::Resume(Target::Task(task.id()))).await;
    f.h.management().prepare_task(task.id()).await.unwrap();
    assert_eq!(peer.connect(config(), end()).await, Err(BtError::Cancelled));
    let (mut s, job) = dial(&task, THEIR, true).await;
    send(&mut s, &negotiate(8)).await;
    send(&mut s, &update(2, b"added", address)).await;
    let fresh = candidates(&mut session, 1).await.pop().unwrap();
    command(&f, Command::Remove(task.id())).await;
    assert_eq!(job.await.unwrap(), Err(BtError::Cancelled));
    assert!(session.next(end()).await.is_err());
    assert_eq!(
        fresh.connect(config(), end()).await,
        Err(BtError::Cancelled)
    );
    f.close().await;
}

#[tokio::test]
async fn dropped_referral_cannot_close_a_separately_handshaken_download() {
    let f = Fixture::new().await;
    let task = f.task(b"data", 4).await;
    stop_on_completion(&task, &f.h).await;
    let mut session = Session::new(&task, settings()).await.unwrap();
    let (mut s, job) = dial(&task, THEIR, true).await;
    let l = tracker::server().await;
    let address = l.local_addr().unwrap();
    send(&mut s, &negotiate(9)).await;
    send(&mut s, &update(2, b"added", address)).await;
    let peer = candidates(&mut session, 1).await.pop().unwrap();
    let connect = peer.clone();
    let fetch = tokio::spawn(async move { connect.connect(cfg([4; 20]), end()).await });
    let (mut source, _) = timeout(TIME, l.accept()).await.unwrap().unwrap();
    source.read_exact(&mut [0; 68]).await.unwrap();
    source
        .write_all(&handshake(task.torrent().info_hash(), [4; 20]))
        .await
        .unwrap();
    assert_eq!(read(&mut source).await, [5, 0]);
    jump(61).await;
    send(&mut s, &update(2, b"dropped", address)).await;
    barrier(&mut s).await;
    assert_eq!(peer.connect(config(), end()).await, Err(BtError::Cancelled));
    send(&mut source, &[5, 0x80]).await;
    send(&mut source, &[1]).await;
    assert_eq!(read(&mut source).await, [2]);
    assert_eq!(read(&mut source).await, request(6, 0, 0, 4));
    send(&mut source, &piece(0, 0, b"data")).await;
    timeout(TIME, fetch).await.unwrap().unwrap().unwrap();
    assert_eq!(fs::read(f.dir.path().join("out")).unwrap(), b"data");
    let _ = job.await.unwrap();
    f.close().await;
}

#[tokio::test]
async fn malformed_pex_does_not_interrupt_an_inflight_piece_or_import_partial_updates() {
    let f = Fixture::new().await;
    let task = f.task(b"data", 4).await;
    let session = Session::new(&task, settings()).await.unwrap();
    let (mut socket, job) = dial(&task, THEIR, true).await;
    send(&mut socket, &negotiate(9)).await;
    send(&mut socket, &[5, 0x80]).await;
    assert_eq!(read(&mut socket).await, [2]);
    // 正文会话中迟到的元数据或坏扩展不能打断后续 PEX 和块请求。
    send(&mut socket, &ext(1, b"bad".to_vec())).await;
    send(&mut socket, &ext(1, b"d8:msg_typei2e5:piecei0ee".to_vec())).await;
    let addr = ([127, 0, 0, 1], 6111).into();
    let added = bytes(&tracker::compact(addr));
    for invalid in [
        dict(&[(b"added", bytes(&[0; 5]))]),
        dict(&[(b"added", added.clone()), (b"added.f", bytes(&[1, 2]))]),
    ] {
        send(&mut socket, &ext(2, invalid)).await;
        barrier(&mut socket).await;
        assert!(session.peers().unwrap().is_empty());
        jump(61).await;
    }
    send(&mut socket, &update(2, b"added", addr)).await;
    barrier(&mut socket).await;
    assert_eq!(session.peers().unwrap().len(), 1);
    jump(61).await;
    send(&mut socket, &[1]).await;
    assert_eq!(read(&mut socket).await, request(6, 0, 0, 4));
    send(
        &mut socket,
        &ext(
            2,
            dict(&[
                (
                    b"added",
                    bytes(&tracker::compact(([127, 0, 0, 1], 6112).into())),
                ),
                (b"dropped", bytes(&[0; 5])),
            ]),
        ),
    )
    .await;
    barrier(&mut socket).await;
    assert_eq!(session.peers().unwrap().len(), 1);
    send(&mut socket, &piece(0, 0, b"data")).await;
    assert_eq!(read(&mut socket).await, [4, 0, 0, 0, 0]);
    assert_eq!(read(&mut socket).await, [3]);
    drop(socket);
    timeout(TIME, job).await.unwrap().unwrap().unwrap();
    assert_eq!(fs::read(f.dir.path().join("out")).unwrap(), b"data");
    f.close().await;
}

#[tokio::test]
async fn conflicting_extension_ids_and_floods_close_only_the_responsible_connection() {
    let f = Fixture::new().await;
    let task = f.task(b"data", 4).await;
    let session = Session::new(&task, settings()).await.unwrap();
    let (mut good, ok) = dial(&task, THEIR, true).await;
    send(&mut good, &negotiate(9)).await;
    let (mut conflict, job) = dial(&task, [5; 20], true).await;
    send(&mut conflict, &negotiate(9)).await;
    send(&mut conflict, &negotiate(15)).await;
    assert_eq!(
        timeout(TIME, job).await.unwrap().unwrap(),
        Err(BtError::Wire)
    );
    let (mut s, job) = dial(&task, [3; 20], true).await;
    for i in 0..4 {
        send(&mut s, &negotiate(9)).await;
        send(
            &mut s,
            &update(2, b"added", ([127, 0, 0, 1], 6110 + i).into()),
        )
        .await;
    }
    assert_eq!(
        timeout(TIME, job).await.unwrap().unwrap(),
        Err(BtError::Wire)
    );
    assert!(session.peers().unwrap().is_empty());
    barrier(&mut good).await;
    drop(good);
    ok.await.unwrap().unwrap();
    f.close().await;
}

#[path = "pex/exchange.rs"]
mod exchange;

#[path = "pex/forward.rs"]
mod forward;
