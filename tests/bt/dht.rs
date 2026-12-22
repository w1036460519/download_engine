//! 三个独立引擎组成的本机 DHT。测试不读取公网引导表，不使用 Tracker。
#[path = "dht/wire.rs"]
mod wire;
use super::*;
use download_kernel::{
    Protocol,
    bt::{
        Swarm,
        dht::{Failure, Node, Settings},
    },
    network::{NetworkError, Policy},
};
use std::{
    net::{Ipv4Addr, SocketAddr, SocketAddrV4},
    sync::Arc,
};
use tokio::net::UdpSocket;

pub(super) fn local() -> SocketAddrV4 {
    SocketAddrV4::new(Ipv4Addr::LOCALHOST, 0)
}
pub(super) fn settings(bootstrap: Vec<SocketAddrV4>, port: u16) -> Settings {
    Settings {
        bootstrap,
        port: port.try_into().unwrap(),
        peer_id: THEIR,
        node: Arc::new(|addr| addr.ip().is_loopback()),
        peer: Arc::new(|addr| addr.ip().is_loopback()),
    }
}
pub(super) async fn node(f: &Fixture, seeds: Vec<SocketAddrV4>, port: u16) -> Node {
    Node::bind(&f.h, local(), settings(seeds, port))
        .await
        .unwrap()
}
async fn command(f: &Fixture, cmd: Command) {
    timeout(TIME, f.h.submit(cmd).await.unwrap().wait())
        .await
        .unwrap()
        .unwrap();
}
async fn jump(seconds: u64) {
    tokio::time::pause();
    tokio::time::advance(Duration::from_secs(seconds)).await;
    tokio::time::resume();
}

pub(super) async fn transfer(f: &Fixture, seed: &Task, data: &[u8], swarm: Swarm) {
    let router = Fixture::new().await;
    let relay = node(&router, vec![], 6100).await;
    transfer_via(f, seed, data, swarm, relay.local_addr()).await;
    relay.shutdown().await;
    router.close().await;
}

pub(super) async fn transfer_via(
    f: &Fixture,
    seed: &Task,
    data: &[u8],
    swarm: Swarm,
    router: SocketAddrV4,
) {
    let b = Fixture::new().await;
    let listener = TcpListener::bind(local()).await.unwrap();
    let source = listener.local_addr().unwrap();
    let a = node(f, vec![router], source.port()).await;
    let mut upload = a.session(seed, swarm).unwrap();
    let published = upload.next(Instant::now() + TIME).await.unwrap();
    assert_eq!((published.responses, published.announced), (1, 1));
    assert!(published.peers.is_empty());
    assert_eq!(a.contacts().unwrap(), vec![router]);
    // 下载端只知道做种方的 UDP 节点。要先发现路由节点，才能拿到另一个 TCP 监听端口。
    let client = node(
        &b,
        vec![a.local_addr()],
        if source.port() == 6200 { 6201 } else { 6200 },
    )
    .await;
    let xt = match swarm {
        Swarm::V1 => format!(
            "btih:{}",
            hex::encode(seed.torrent().info_hash_v1().unwrap())
        ),
        Swarm::V2 => format!(
            "btmh:1220{}",
            hex::encode(seed.torrent().info_hash_v2().unwrap())
        ),
    };
    let pending = magnet::add(&b, &format!("magnet:?xt=urn:{xt}"), false).await;
    let mut session = client.public_magnet(&pending, swarm).unwrap();
    let mut report = session.next(Instant::now() + TIME).await.unwrap();
    assert_eq!(report.announced, 0);
    assert_eq!(report.responses, 2);
    assert!(client.contacts().unwrap().contains(&router));
    assert_eq!(report.peers.len(), 1);
    let candidate = report.peers.pop().unwrap();
    assert_eq!(candidate.address(), source);
    assert_eq!(b.h.active().await.unwrap().downloads, 0);
    assert_eq!(b.h.bandwidth().usage(Scope::Direction(Down)).transferred, 0);
    let serve = || async {
        let (s, _) = timeout(TIME, listener.accept()).await.unwrap().unwrap();
        seed.accept(s, mse::required(), Instant::now() + TIME)
            .await
            .unwrap();
    };
    let cfg = Config {
        peer_id: THEIR,
        expected_peer: Some(OUR),
        ..mse::required()
    };
    let ((), metadata) = tokio::join!(serve(), candidate.fetch(cfg, Instant::now() + TIME));
    let (task, peers) = session
        .bind(
            metadata.unwrap(),
            vec![b.selected("out", data.len() as u64)],
        )
        .await
        .unwrap();
    assert_eq!(task.id(), pending.id());
    stop_on_completion(&task, &b.h).await;
    let ((), done) = tokio::join!(serve(), peers[0].connect(cfg, Instant::now() + TIME));
    done.unwrap();
    assert_eq!(fs::read(b.dir.path().join("out")).unwrap(), data);
    assert_eq!(b.h.bt_handshakes().outgoing.mse_rc4, 2);
    let traffic = b.h.bandwidth().bt_traffic();
    assert!(traffic.dht.received > 0 && traffic.dht.sent > 0);
    assert!(traffic.peer_tcp.received > data.len() as u128 && traffic.peer_tcp.sent > 0);
    assert_eq!(traffic.body.received, data.len() as u128);
    assert_eq!(
        traffic.total.received,
        traffic.dht.received + traffic.peer_tcp.received
    );
    assert_eq!(traffic.total.sent, traffic.dht.sent + traffic.peer_tcp.sent);
    assert_eq!(
        session.next(Instant::now() + TIME).await.err(),
        Some(Failure::Closed)
    );
    client.shutdown().await;
    assert!(!b.h.network().usage().dht_bound);
    a.shutdown().await;
    b.close().await;
}

#[tokio::test]
async fn v1_dht_bootstraps_follows_referral_finds_source_and_downloads_over_mse() {
    let f = Fixture::new().await;
    let data = mse::content();
    let seed = mse::seed(&f, &data).await;
    transfer(&f, &seed, &data, Swarm::V1).await;
    f.close().await;
}

#[tokio::test]
async fn private_task_and_cross_engine_handles_cannot_open_a_dht_session() {
    let f = Fixture::new().await;
    let b = Fixture::new().await;
    let mut meta = single(b"abc", 3);
    meta.truncate(meta.len() - 2);
    meta.extend(b"7:privatei1eee");
    let t = Torrent::parse(&meta)
        .unwrap()
        .add(&f.h, vec![f.selected("p", 3)], false)
        .await
        .unwrap();
    let client = node(&f, vec![], 6000).await;
    assert!(matches!(
        client.session(&t, Swarm::V1),
        Err(Failure::Private)
    ));
    let t = b.task(b"abc", 3).await;
    assert!(matches!(
        client.session(&t, Swarm::V1),
        Err(Failure::Invalid)
    ));
    assert_eq!(f.h.network().usage().recent_dials, 0);
    assert_eq!(
        f.h.bandwidth().control_usage(Upload).messages.transferred,
        0
    );
    client.shutdown().await;
    f.close().await;
    b.close().await;
}

#[tokio::test]
async fn network_policy_blocks_binding_and_network_rotation_releases_port() {
    let f = Fixture::new().await;
    f.h.network()
        .configure(
            common::limits(),
            Policy {
                p2p: false,
                ..Policy::default()
            },
        )
        .unwrap();
    assert!(matches!(
        Node::bind(&f.h, local(), settings(vec![], 6000)).await,
        Err(Failure::Network(NetworkError::Policy))
    ));
    f.h.network()
        .configure(common::limits(), Policy::default())
        .unwrap();
    let client = node(&f, vec![], 6000).await;
    assert!(matches!(
        Node::bind(&f.h, local(), settings(vec![], 6001)).await,
        Err(Failure::Network(NetworkError::Capacity))
    ));
    let addr = client.local_addr();
    let t = f.task(b"data", 4).await;
    let mut s = client.session(&t, Swarm::V1).unwrap();
    assert!(matches!(client.session(&t, Swarm::V1), Err(Failure::Busy)));
    f.h.network().network_changed().unwrap();
    assert_eq!(
        s.next(Instant::now() + TIME).await.err(),
        Some(Failure::Closed)
    );
    client.shutdown().await;
    assert!(!f.h.network().usage().dht_bound);
    let _socket = UdpSocket::bind(addr).await.unwrap();
    f.close().await;
}

#[tokio::test]
async fn pause_during_lookup_drops_transaction_and_does_not_restart_manual_pause() {
    let f = Fixture::new().await;
    let remote = UdpSocket::bind(local()).await.unwrap();
    let SocketAddr::V4(addr) = remote.local_addr().unwrap() else {
        panic!()
    };
    let client = node(&f, vec![addr], 6000).await;
    let task = f.task(b"data", 4).await;
    let mut session = client.session(&task, Swarm::V1).unwrap();
    let work = tokio::spawn(async move {
        session
            .next(Instant::now() + Duration::from_secs(600))
            .await
    });
    let mut raw = [0; 1024];
    timeout(TIME, remote.recv_from(&mut raw))
        .await
        .unwrap()
        .unwrap();
    command(&f, Command::Pause(Target::Task(task.id()))).await;
    assert_eq!(f.h.network().usage().discoveries, 0);
    command(&f, Command::Pause(Target::Protocol(Protocol::Bt))).await;
    jump(90).await;
    command(&f, Command::Resume(Target::Protocol(Protocol::Bt))).await;
    assert!(
        timeout(Duration::from_millis(30), remote.recv_from(&mut raw))
            .await
            .is_err()
    );
    command(&f, Command::Resume(Target::Task(task.id()))).await;
    f.h.management().prepare_task(task.id()).await.unwrap();
    timeout(TIME, remote.recv_from(&mut raw))
        .await
        .unwrap()
        .unwrap();
    command(&f, Command::Remove(task.id())).await;
    assert!(matches!(
        work.await.unwrap(),
        Err(Failure::Closed
            | Failure::Kernel(download_kernel::Error::Missing | download_kernel::Error::Deleting))
    ));
    assert_eq!(f.h.network().usage().discoveries, 0);
    client.shutdown().await;
    f.close().await;
}

#[tokio::test]
async fn first_verified_data_wakes_lookup_for_publication_without_waiting_for_empty_retry() {
    let f = Fixture::new().await;
    let router = Fixture::new().await;
    let relay = node(&router, vec![], 6100).await;
    let client = node(&f, vec![relay.local_addr()], 6200).await;
    let task = f.task(b"abcdefgh", 4).await;
    let mut session = client.session(&task, Swarm::V1).unwrap();
    let initial = session.next(Instant::now() + TIME).await.unwrap();
    assert_eq!(initial.announced, 0);
    assert!(initial.peers.is_empty());
    let work = tokio::spawn(async move { session.next(Instant::now() + TIME).await });
    let (mut socket, job) = outbound(&task).await;
    start(&mut socket, 0xc0, 0).await;
    assert_eq!(read(&mut socket).await, request(6, 0, 0, 4));
    send(&mut socket, &piece(0, 0, b"abcd")).await;
    assert_eq!(read(&mut socket).await, [4, 0, 0, 0, 0]);
    assert_eq!(read(&mut socket).await, request(6, 1, 0, 4));
    let published = work.await.unwrap().unwrap();
    assert_eq!(published.announced, 1);
    assert!(Instant::now() < initial.next);
    let view = f.h.snapshot(task.id()).await.unwrap();
    assert_eq!(
        (view.task.download, view.task.shareable),
        (Download::Active, 4)
    );
    send(&mut socket, &piece(1, 0, b"efgh")).await;
    assert_eq!(read(&mut socket).await, [4, 0, 0, 0, 1]);
    assert_eq!(read(&mut socket).await, [3]);
    drop(socket);
    job.await.unwrap().unwrap();
    client.shutdown().await;
    relay.shutdown().await;
    f.close().await;
    router.close().await;
}
