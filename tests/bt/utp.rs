//! 所有数据只经过回环端口。故障注入器只看固定 UDP 头，不复用传输层解析逻辑。
use super::*;
use download_kernel::bt::{Swarm, UtpEndpoint};
use std::sync::Arc;
use tokio::net::UdpSocket;

pub(crate) async fn bind(f: &Fixture) -> UtpEndpoint {
    UtpEndpoint::bind(
        &f.h,
        ([127, 0, 0, 1], 0).into(),
        Arc::new(|a| a.ip().is_loopback()),
    )
    .await
    .unwrap()
}
fn remote() -> Config {
    Config {
        peer_id: THEIR,
        expected_peer: Some(OUR),
        ..mse::required()
    }
}

#[tokio::test]
async fn utp_recovers_missing_and_duplicate_encrypted_payload_without_double_counting() {
    let (a, b) = (Fixture::new().await, Fixture::new().await);
    let data = mse::content();
    let seed = mse::seed(&a, &data).await;
    // 准备种子时已通过 TCP 下载，µTP 传输仅核对其后的增量。
    let initial = a.h.bandwidth().bt_traffic();
    let dest = b.task(&data, 16384).await;
    stop_on_completion(&dest, &b.h).await;
    let (server, client) = (bind(&a).await, bind(&b).await);
    let (from, to) = (server.local_addr(), client.local_addr());
    let relay = UdpSocket::bind("127.0.0.1:0").await.unwrap();
    let address = relay.local_addr().unwrap();
    let proxy = tokio::spawn(async move {
        let mut buf = [0; 4096];
        let mut wire_sent = 0;
        let mut lost = None;
        let mut duplicated = false;
        let mut dropped_fin = false;
        let mut dropped_ack = false;
        let mut recovered = false;
        let mut fin = None;
        loop {
            let (n, src) = relay.recv_from(&mut buf).await.unwrap();
            let dest = if src == from {
                wire_sent += n as u128;
                to
            } else {
                assert_eq!(src, to);
                from
            };
            if src == from && buf[0] == 1 && n >= 1000 {
                let seq = [buf[16], buf[17]];
                if lost.is_none() {
                    lost = Some(seq);
                    continue;
                }
                if lost == Some(seq) {
                    recovered = true;
                } else if !duplicated {
                    relay.send_to(&buf[..n], dest).await.unwrap();
                    duplicated = true;
                }
            }
            if src == to && buf[0] == 0x11 {
                assert!(duplicated && recovered);
                if !dropped_fin {
                    dropped_fin = true;
                    continue;
                }
                fin = Some([buf[16], buf[17]]);
            }
            let last = src == from && buf[0] == 0x21 && fin == Some([buf[18], buf[19]]);
            if last && !dropped_ack {
                dropped_ack = true;
                continue;
            }
            relay.send_to(&buf[..n], dest).await.unwrap();
            if last {
                return wire_sent;
            }
        }
    });
    let deadline = Instant::now() + TIME;
    let (send, recv) = tokio::join!(
        Box::pin(seed.accept_utp(&server, mse::required(), deadline)),
        Box::pin(dest.connect_utp(&client, address, Swarm::V1, remote(), deadline))
    );
    assert_eq!((send, recv), (Ok(()), Ok(())));
    let wire_sent = timeout(TIME, proxy).await.unwrap().unwrap();
    let upload = a.h.bandwidth().bt_traffic();
    let download = b.h.bandwidth().bt_traffic();
    assert_eq!(upload.peer_tcp, initial.peer_tcp);
    assert_eq!(upload.total.sent - initial.total.sent, upload.peer_utp.sent);
    assert_eq!(
        upload.total.received - initial.total.received,
        upload.peer_utp.received
    );
    assert_eq!(download.total, download.peer_utp);
    assert_eq!(upload.body.sent, data.len() as u128);
    assert_eq!(download.body.received, upload.body.sent);
    assert_eq!(upload.peer_utp.sent, wire_sent);
    assert!(wire_sent > upload.body.sent);
    assert!(download.peer_utp.received > download.body.received);
    assert!(server.retransmissions() > 0 && client.retransmissions() >= 2);
    assert_eq!(fs::read(b.dir.path().join("out")).unwrap(), data);
    let n = data.len() as u128;
    assert_eq!(
        a.h.bandwidth().usage(Scope::Direction(Upload)).transferred,
        n
    );
    assert_eq!(b.h.bandwidth().usage(Scope::Direction(Down)).transferred, n);
    assert_eq!(a.h.snapshot(seed.id()).await.unwrap().task.uploaded, n);
    assert!(dest.received_only_via_mse());
    server.shutdown().await;
    client.shutdown().await;
    a.close().await;
    b.close().await;
}

#[tokio::test]
async fn pure_v2_magnet_and_file_use_same_port_and_live_global_budget() {
    use download_kernel::{Limit, network::Path};
    let (a, b) = (Fixture::new().await, Fixture::new().await);
    let (seed, data) = v2::dht_seed(&a).await;
    let hash = seed.torrent().info_hash_v2().unwrap();
    let pending = magnet::add(
        &b,
        &format!("magnet:?xt=urn:btmh:1220{}", hex::encode(hash)),
        false,
    )
    .await;
    let (server, client) = (bind(&a).await, bind(&b).await);
    let address = server.local_addr();
    let deadline = Instant::now() + TIME;
    let bw = b.h.bandwidth();
    bw.set_limit(Scope::Combined, Limit::Blocked);
    let (send, meta) = tokio::join!(
        Box::pin(seed.accept_utp(&server, mse::required(), deadline)),
        Box::pin(pending.fetch_utp(&client, address, Swarm::V2, remote(), deadline))
    );
    send.unwrap();
    let torrent = meta.unwrap().into_torrent();
    assert_eq!(torrent.info_hash_v2(), Some(hash));
    assert_eq!(bw.usage(Scope::Combined).transferred, 0);
    let dest = pending
        .bind(torrent, vec![b.selected("out", data.len() as u64)])
        .await
        .unwrap();
    stop_on_completion(&dest, &b.h).await;
    let release = async {
        loop {
            let incoming = a.h.network().connections(seed.id());
            let outgoing = b.h.network().connections(dest.id());
            if let ([i], [o]) = (incoming.as_slice(), outgoing.as_slice()) {
                assert!(i.inbound && !o.inbound);
                assert_eq!((i.path, o.path), (Path::Utp, Path::Utp));
                break;
            }
            tokio::task::yield_now().await;
        }
        tokio::time::sleep(Duration::from_millis(60)).await;
        assert_eq!(bw.usage(Scope::Combined).transferred, 0);
        assert_eq!(a.h.snapshot(seed.id()).await.unwrap().task.uploaded, 0);
        bw.set_limit(Scope::Combined, Limit::Unlimited);
    };
    let (send, recv, resumed) = tokio::join!(
        Box::pin(seed.accept_utp(&server, mse::required(), deadline)),
        Box::pin(dest.connect_utp(&client, address, Swarm::V2, remote(), deadline)),
        timeout(TIME, release)
    );
    assert_eq!((send, recv), (Ok(()), Ok(())));
    resumed.unwrap();
    assert_eq!(fs::read(b.dir.path().join("out")).unwrap(), data);
    assert_eq!(bw.usage(Scope::Combined).transferred, data.len() as u128);
    server.shutdown().await;
    client.shutdown().await;
    a.close().await;
    b.close().await;
}

#[tokio::test]
async fn binding_is_exclusive_and_network_changes_revoke_old_handles() {
    use download_kernel::network::{NetworkError, Policy, Proxy};
    let f = Fixture::new().await;
    let other = Fixture::new().await;
    let ep = bind(&f).await;
    let addr = ep.local_addr();
    let net = f.h.network();
    assert!(net.usage().utp_bound);
    let open = || UtpEndpoint::bind(&f.h, ([127, 0, 0, 1], 0).into(), Arc::new(|_| true));
    assert!(matches!(
        open().await,
        Err(BtError::Network(NetworkError::Capacity))
    ));
    let d = Instant::now() + TIME;
    let stranger = other.task(b"other", 4).await;
    assert_eq!(
        stranger.accept_utp(&ep, config(), d).await,
        Err(BtError::Network(NetworkError::Stale))
    );
    let mut meta = single(b"abc", 3);
    meta.truncate(meta.len() - 2);
    meta.extend(b"7:privatei1eee");
    let private = Torrent::parse(&meta)
        .unwrap()
        .add(&f.h, vec![f.selected("private", 3)], false)
        .await
        .unwrap();
    assert_eq!(
        private.accept_utp(&ep, config(), d).await,
        Err(BtError::Unsupported)
    );
    assert_eq!(
        private.connect_utp(&ep, addr, Swarm::V1, config(), d).await,
        Err(BtError::Unsupported)
    );
    assert_eq!(net.usage().recent_dials, 0);
    net.network_changed().unwrap();
    timeout(TIME, ep.shutdown()).await.unwrap();
    assert!(!net.usage().utp_bound);
    let _socket = UdpSocket::bind(addr).await.unwrap();
    for policy in [
        Policy {
            p2p: false,
            ..Default::default()
        },
        Policy {
            proxy: Some(Proxy {
                address: addr,
                profile: 1,
            }),
            ..Default::default()
        },
    ] {
        net.configure(common::limits(), policy).unwrap();
        assert!(matches!(
            open().await,
            Err(BtError::Network(NetworkError::Policy))
        ));
    }
    f.close().await;
    other.close().await;
}

async fn command(f: &Fixture, command: Command) {
    timeout(TIME, f.h.submit(command).await.unwrap().wait())
        .await
        .unwrap()
        .unwrap();
}

#[tokio::test]
async fn pause_interrupts_passive_wait_and_a_zero_window_handshake() {
    let f = Fixture::new().await;
    let ep = bind(&f).await;
    let task = f.task(b"abcd", 4).await;
    let id = task.id();
    let server = UdpSocket::bind("127.0.0.1:0").await.unwrap();
    let deadline = Instant::now() + TIME;
    let passive = task.accept_utp(&ep, config(), deadline);
    tokio::pin!(passive);
    assert!(
        timeout(Duration::from_millis(30), &mut passive)
            .await
            .is_err()
    );
    command(&f, Command::Pause(Target::Task(id))).await;
    assert_eq!(
        timeout(Duration::from_secs(1), passive).await.unwrap(),
        Err(BtError::Cancelled)
    );
    command(&f, Command::Resume(Target::Task(id))).await;
    f.h.management().prepare_task(id).await.unwrap();
    let remote = server.local_addr().unwrap();
    let dial = {
        let task = task.clone();
        let ep = ep.clone();
        tokio::spawn(async move {
            task.connect_utp(&ep, remote, Swarm::V1, config(), deadline)
                .await
        })
    };
    let mut buf = [0u8; 1024];
    let (n, addr) = timeout(TIME, server.recv_from(&mut buf))
        .await
        .unwrap()
        .unwrap();
    assert_eq!((n, buf[0], addr), (20, 0x41, ep.local_addr()));
    let mut response = [0u8; 20];
    response[0] = 0x21;
    response[2..4].copy_from_slice(&buf[2..4]);
    response[16..18].copy_from_slice(&120u16.to_be_bytes());
    response[18..20].copy_from_slice(&buf[16..18]);
    server.send_to(&response, addr).await.unwrap();
    // 对端零窗口只允许探测一个字节。此后任何取消都不应等待下一次 RTO。
    let (n, _) = timeout(TIME, server.recv_from(&mut buf))
        .await
        .unwrap()
        .unwrap();
    assert_eq!((n, buf[0]), (21, 1));
    command(&f, Command::Pause(Target::Task(id))).await;
    assert!(
        timeout(Duration::from_millis(800), dial)
            .await
            .unwrap()
            .unwrap()
            .is_err()
    );
    assert_eq!(f.h.network().usage().dialing, 0);
    assert_eq!(f.h.bandwidth().usage(Scope::Combined).transferred, 0);
    assert!(
        timeout(Duration::from_millis(100), server.recv_from(&mut buf))
            .await
            .is_err()
    );
    ep.shutdown().await;
    f.close().await;
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn ratio_stop_drains_the_last_authorized_segment_on_the_shared_port() {
    let a = Fixture::new().await;
    let data = mse::content();
    let seed = mse::seed(&a, &data).await;
    let server = bind(&a).await;
    command(
        &a,
        Command::Policy(
            seed.id(),
            download_kernel::SharePolicy::Ratio(3.try_into().unwrap()),
        ),
    )
    .await;
    for copy in 1..=3 {
        let b = Fixture::new().await;
        let client = bind(&b).await;
        let dest = b.task(&data, 16384).await;
        stop_on_completion(&dest, &b.h).await;
        let d = Instant::now() + TIME;
        let (send, recv) = tokio::join!(
            Box::pin(seed.accept_utp(&server, mse::required(), d)),
            Box::pin(dest.connect_utp(&client, server.local_addr(), Swarm::V1, remote(), d))
        );
        assert_eq!((send, recv), (Ok(()), Ok(())), "第 {copy} 次分享");
        let task = a.h.snapshot(seed.id()).await.unwrap().task;
        assert_eq!(task.uploaded, copy * data.len() as u128);
        assert_eq!(task.share == Share::TargetReached, copy == 3);
        assert_eq!(fs::read(b.dir.path().join("out")).unwrap(), data);
        client.shutdown().await;
        b.close().await;
    }
    server.shutdown().await;
    a.close().await;
}

// 只有最初的做种端提供资源。第二个实例从 btmh 开始，取得完整文件后继续给第三方做种。
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn dht_candidate_keeps_seeding_on_the_same_utp_port_after_v2_download() {
    let (a, b, c) = (
        Fixture::new().await,
        Fixture::new().await,
        Fixture::new().await,
    );
    let (seed, data) = v2::dht_seed(&a).await;
    let (source, shared, third) = (bind(&a).await, bind(&b).await, bind(&c).await);
    let relay = dht::node(&c, vec![], third.local_addr().port()).await;
    let publisher = dht::node(&a, vec![relay.local_addr()], source.local_addr().port()).await;
    let lookup = dht::node(&b, vec![publisher.local_addr()], shared.local_addr().port()).await;
    let d = Instant::now() + TIME;
    let mut publication = publisher.session(&seed, Swarm::V2).unwrap();
    assert_eq!(publication.next(d).await.unwrap().announced, 1);
    let hash = seed.torrent().info_hash_v2().unwrap();
    let pending = magnet::add(
        &b,
        &format!("magnet:?xt=urn:btmh:1220{}", hex::encode(hash)),
        false,
    )
    .await;
    let mut search = lookup.public_magnet(&pending, Swarm::V2).unwrap();
    let candidate = search.next(d).await.unwrap().peers.pop().unwrap();
    assert_eq!(candidate.address(), source.local_addr());
    let (service, metadata) = tokio::join!(
        Box::pin(seed.accept_utp(&source, mse::required(), d)),
        Box::pin(candidate.fetch_utp(&shared, remote(), d))
    );
    service.unwrap();
    let (task, mut promoted) = search
        .bind(
            metadata.unwrap(),
            vec![b.selected("out", data.len() as u64)],
        )
        .await
        .unwrap();
    assert_eq!(task.torrent().info_hash_v2(), Some(hash));
    let peer = promoted.pop().unwrap();
    let original = {
        let ep = source.clone();
        tokio::spawn(async move { seed.accept_utp(&ep, mse::required(), d).await })
    };
    let download = {
        let ep = shared.clone();
        tokio::spawn(async move { peer.connect_utp(&ep, remote(), d).await })
    };
    timeout(TIME, async {
        while b.h.snapshot(task.id()).await.unwrap().task.download != Download::Completed {
            assert!(!download.is_finished());
            tokio::time::sleep(Duration::from_millis(5)).await;
        }
    })
    .await
    .unwrap();
    let copy = v2::discovery_task(&c).await;
    stop_on_completion(&copy, &c.h).await;
    let server_cfg = Config {
        expected_peer: Some([3; 20]),
        ..remote()
    };
    let client_cfg = Config {
        peer_id: [3; 20],
        expected_peer: Some(THEIR),
        ..mse::required()
    };
    let (up, down) = tokio::join!(
        Box::pin(task.accept_utp(&shared, server_cfg, d)),
        Box::pin(copy.connect_utp(&third, shared.local_addr(), Swarm::V2, client_cfg, d))
    );
    assert_eq!((up, down), (Ok(()), Ok(())));
    assert_eq!(fs::read(c.dir.path().join("out")).unwrap(), data);
    assert_eq!(
        b.h.snapshot(task.id()).await.unwrap().task.uploaded,
        data.len() as u128
    );
    assert_eq!(b.h.network().connections(task.id()).len(), 1);
    assert!(!download.is_finished() && !original.is_finished());
    timeout(TIME, shared.shutdown()).await.unwrap();
    assert_eq!(download.await.unwrap(), Err(BtError::Cancelled));
    assert!(b.h.network().usage().dht_bound);
    source.shutdown().await;
    assert_eq!(original.await.unwrap(), Err(BtError::Cancelled));
    third.shutdown().await;
    lookup.shutdown().await;
    publisher.shutdown().await;
    relay.shutdown().await;
    a.close().await;
    b.close().await;
    c.close().await;
}

#[tokio::test]
async fn dual_stack_utp_slots_are_independent_and_reusable() {
    let f = Fixture::new().await;
    let v4 = bind(&f).await;
    let addr = (std::net::Ipv6Addr::LOCALHOST, v4.local_addr().port()).into();
    let bind6 = || UtpEndpoint::bind(&f.h, addr, Arc::new(|a| a.ip().is_loopback()));
    let v6 = bind6().await.unwrap();
    assert_eq!(v6.local_addr(), addr);
    assert!(matches!(
        bind6().await,
        Err(BtError::Network(
            download_kernel::network::NetworkError::Capacity
        ))
    ));
    v4.shutdown().await;
    assert!(f.h.network().usage().utp_bound);
    let v4 = bind(&f).await;
    v6.shutdown().await;
    assert!(f.h.network().usage().utp_bound);
    let v6 = bind6().await.unwrap();
    f.h.network().network_changed().unwrap();
    timeout(TIME, async {
        tokio::join!(v4.shutdown(), v6.shutdown());
    })
    .await
    .unwrap();
    assert!(!f.h.network().usage().utp_bound);
    f.close().await;
}
