//! A、B、C 使用三个独立内核。B 离线以后才让 C 获得数据，杜绝由 B 提供正文的假阳性。
use super::*;
#[cfg(all(target_os = "macos", target_arch = "aarch64"))]
#[path = "libtorrent_broker.rs"]
mod libtorrent_broker;
use std::sync::atomic::{AtomicBool, Ordering};

fn advertised(id: [u8; 20], address: SocketAddr, accept: bool) -> Arc<BtConfig> {
    let mut config = config_for(id, address, accept);
    let exchange = Arc::get_mut(&mut config).unwrap().pex.as_mut().unwrap();
    exchange.port = Some(address.port().try_into().unwrap());
    config
}

async fn connected(app: &Runtime, expected: usize) {
    timeout(TIME, async {
        loop {
            let net = app.management().session().await.unwrap().network;
            if net.connected == expected && net.negotiations == 0 {
                return;
            }
            tokio::time::sleep(Duration::from_millis(5)).await;
        }
    })
    .await
    .expect("peer handshake");
}

#[tokio::test]
async fn direct_pex_keeps_downloading_when_b_goes_offline() {
    three_peers(Path::Direct).await;
}

#[tokio::test]
async fn coordinated_utp_keeps_downloading_when_b_goes_offline() {
    three_peers(Path::TcpBroker).await;
}

#[tokio::test]
async fn outbound_only_initiator_uses_mapping_observed_by_utp_broker() {
    three_peers(Path::UtpBroker).await;
}

#[tokio::test]
async fn mutual_pex_invitation_can_reach_a_during_direct_retry_backoff() {
    three_peers(Path::MutualPex).await;
}

#[derive(Clone, Copy, PartialEq)]
enum Path {
    Direct,
    TcpBroker,
    UtpBroker,
    MutualPex,
}

async fn invite_during_backoff(a: &Runtime, c: &Runtime, uploader: &BtTask, reveal_a: &AtomicBool) {
    use download_kernel::network::{Failure, NetworkError};
    timeout(TIME, async {
        for app in [a, c] {
            loop {
                let traffic = app.management().session().await.unwrap().bt_traffic;
                if traffic.peer_utp.sent > 0 {
                    break;
                }
                tokio::task::yield_now().await;
            }
        }
    })
    .await
    .expect("both peers attempted direct µTP");
    // 模拟 B 暂不允许转发 A 的地址。C 先得到拒绝并进入 10 秒直连退避。
    reveal_a.store(false, Ordering::SeqCst);
    advance_peer_clock(6).await;
    peer_failed(
        uploader,
        BtError::Network(NetworkError::Failed(Failure::Timeout)),
    )
    .await;
    assert_eq!(c.management().session().await.unwrap().network.dialing, 0);
    assert_eq!(a.management().session().await.unwrap().network.dialing, 1);
    // 允许 B 处理 A 的请求，C 的普通直连仍在冷却，本次邀请可单独取得一次机会。
    reveal_a.store(true, Ordering::SeqCst);
    advance_peer_clock(5).await;
    timeout(Duration::from_secs(4), connected(c, 3))
        .await
        .expect("invitation while cooling down");
}

async fn three_peers(path: Path) {
    let coordinated = path != Path::Direct;
    let mutual = path == Path::MutualPex;
    let (da, db, dc) = (
        tempfile::tempdir().unwrap(),
        tempfile::tempdir().unwrap(),
        tempfile::tempdir().unwrap(),
    );
    let (a, mut b, mut c) = (
        open_with_sources(&da, 2).await,
        open(&db).await,
        if mutual {
            // C 的普通直连先到期，以便在 A 发出协调请求之前观察 C 的真实退避。
            let mut limits = common::limits();
            limits.attempt_timeout = TIME / 2;
            open_with_limits(&dc, limits).await
        } else {
            open(&dc).await
        },
    );
    let (ta, tb, tc) = (server().await, server().await, server().await);
    let (listener, seed) = (server().await, server().await);
    let broker = listener.local_addr().unwrap();
    let direct = server().await;
    let blocked = refuse_direct().await;
    let reserved = refuse_direct().await;
    let origin = reserved.local_addr().unwrap();
    let target = if coordinated {
        blocked.local_addr().unwrap()
    } else {
        direct.local_addr().unwrap()
    };
    // 双向场景中 B 立即相互引荐。其它场景只在 A 的直接 µTP SYN 到达后才允许 B 公开 A。
    let reveal_a = Arc::new(AtomicBool::new(mutual));
    let allow = reveal_a.clone();
    let mut cfg = config_for([3; 20], dht::local().into(), false);
    Arc::get_mut(&mut cfg)
        .unwrap()
        .pex
        .as_mut()
        .unwrap()
        .forward = Arc::new(move |to, addr| {
        to.ip().is_loopback()
            && (addr == target || (addr == origin && allow.load(Ordering::SeqCst)))
    });
    b.listen_bt(listener, cfg.clone(), Arc::new(|a| a.ip().is_loopback()))
        .unwrap();
    // 关闭 A 的入站和端口声明时，让 A 经已有出站 µTP 连接引荐，C 仍走 TCP。
    let a_broker = if path == Path::UtpBroker {
        b.listen_bt_utp(cfg.clone()).await.unwrap();
        b.bt_utp_addr().await.unwrap()
    } else {
        broker
    };
    let mut middle = b.add_bt(source(&db, &tb, false), cfg, false).await.unwrap();
    reply(&tb, &response(&[])).await;
    wait(&mut middle, BtState::Downloading).await;

    let cfg = advertised(THEIR, target, coordinated);
    if !coordinated {
        c.listen_bt(direct, cfg.clone(), Arc::new(|a| a.ip().is_loopback()))
            .unwrap();
    }
    let mut uploader = c.add_bt(source(&dc, &tc, false), cfg, false).await.unwrap();
    let mut list = compact(broker);
    list.extend(compact(seed.local_addr().unwrap()));
    reply(&tc, &response(&list)).await;
    let (mut seeder, _) = timeout(TIME, seed.accept()).await.unwrap().unwrap();
    let mut hello = [0; 68];
    timeout(TIME, seeder.read_exact(&mut hello))
        .await
        .unwrap()
        .unwrap();
    let hash = tracker::torrent(&[endpoint(&tc)], false).info_hash();
    assert_eq!(hello.as_slice(), extended(hash, THEIR));
    seeder.write_all(&handshake(hash, [4; 20])).await.unwrap();
    connected(&c, 2).await;

    // 双向场景由 C 自己绑定目标端口，没有通用 µTP 监听，两端的普通 SYN 均无人应答。
    let blocked = (!mutual).then_some(blocked);
    drop(reserved);
    let mut downloader = a
        .add_bt(
            source(&da, &ta, false),
            if path == Path::UtpBroker {
                config_for(OUR, origin, false)
            } else {
                advertised(OUR, origin, false)
            },
            false,
        )
        .await
        .unwrap();
    reply(&ta, &response(&compact(a_broker))).await;
    let mut via = None;
    if mutual {
        invite_during_backoff(&a, &c, &uploader, &reveal_a).await;
    } else if let Some(blocked) = blocked.filter(|_| coordinated) {
        let mut packet = [0; 64];
        let (n, addr) = timeout(TIME, blocked.recv_from(&mut packet))
            .await
            .unwrap()
            .unwrap();
        assert_eq!((packet[0], addr), (0x41, origin));
        if path == Path::UtpBroker {
            let links = a.management().connections(downloader.id()).await.unwrap();
            assert_eq!(links.len(), 1);
            via = Some(links[0].id);
        }
        reveal_a.store(true, Ordering::SeqCst);
        packet[0] = 0x31;
        blocked.send_to(&packet[..n], addr).await.unwrap();
    }
    tokio::join!(connected(&a, 2), connected(&b, 2), connected(&c, 3));
    // B、C 各占一个候选名额，C 的 TCP、µTP 和会合不能额外占用候选名额。
    assert_eq!(a.management().session().await.unwrap().network.sources, 2);
    assert_eq!(a.bt_utp_addr().await, None);
    let before = b.management().session().await.unwrap();
    assert_eq!(before.bt_traffic.body.sent, 0);
    b.set_online(false).await.unwrap();
    // 禁网后 B 立即释放端口。UDP 对端可能收不到 FIN，不能依赖 A 立即察觉 B 离线。
    let offline = b.management().session().await.unwrap();
    assert_eq!(
        (offline.network.occupied, offline.bt_traffic.body.sent),
        (0, 0)
    );
    connected(&c, 2).await;
    if via.is_none() {
        connected(&a, 1).await;
    }
    download(&mut seeder).await;
    tokio::join!(finished(&ta), finished(&tc));
    wait(&mut uploader, BtState::Seeding).await;
    wait(&mut downloader, BtState::Seeding).await;
    assert_eq!(fs::read(da.path().join("out")).unwrap(), b"data");
    let left = a.management().session().await.unwrap().bt_traffic;
    let right = c.management().session().await.unwrap().bt_traffic;
    assert_eq!((left.body.received, right.body.sent), (4, 4));
    assert_eq!(left.peer_utp.received > 0, coordinated);
    assert_eq!(right.peer_utp.sent > 0, coordinated);
    check_quality(&a, &b, &c, path).await;
    if let Some(id) = via {
        // A 从 C 下载期间 B 已离线。推进超过测试配置的空闲期限，旧的 A–B 连接必须释放。
        advance_peer_clock((TIME * 4).as_secs() + 1).await;
        timeout(TIME, async {
            while a
                .management()
                .connections(downloader.id())
                .await
                .unwrap()
                .iter()
                .any(|c| c.id == id)
            {
                tokio::task::yield_now().await;
            }
        })
        .await
        .expect("idle µTP broker release");
    }
    for app in [a, b, c] {
        app.set_online(false).await.unwrap();
        let view = app.management().session().await.unwrap();
        assert_eq!(
            (
                view.network.occupied,
                view.network.streams,
                view.network.dialing
            ),
            (0, 0, 0)
        );
        assert_eq!(view.windows, Default::default());
        app.shutdown().await.unwrap();
    }
}

// A 的路径贡献按连接首个已验分片计量。B 分别发两条控制帧，不获得 A 或 C 的成功数。
async fn check_quality(a: &Runtime, b: &Runtime, c: &Runtime, path: Path) {
    use download_kernel::bt::quality::Sample;
    let a = a.management().session().await.unwrap().bt_quality;
    let b = b.management().session().await.unwrap().bt_quality;
    let c = c.management().session().await.unwrap().bt_quality;
    let coordinated = u64::from(path != Path::Direct);
    let mutual = u64::from(path == Path::MutualPex);
    assert_eq!(a.pex_added, 1);
    assert_eq!(a.direct.delivered, 1 - coordinated);
    assert_eq!(
        (a.requests.sent, a.requests.accepted),
        (coordinated, coordinated)
    );
    assert_eq!(
        (a.initiator.syn_sent, a.initiator.delivered),
        (coordinated, coordinated)
    );
    let expected = Sample {
        successes: coordinated,
        settled: coordinated,
    };
    assert_eq!(a.rates.response, expected);
    assert_eq!(a.rates.connection, expected);
    assert_eq!(a.rates.punch, expected);
    assert_eq!(a.rates.download, expected);
    assert_eq!(
        (b.relay.queued, b.relay.connect_frames_sent),
        (coordinated, 2 * coordinated)
    );
    assert_eq!(b.relay.rejected, mutual);
    assert_eq!(b.rates, Default::default());
    assert_eq!(c.requests.rejected, mutual);
    assert_eq!(
        c.rates.connection,
        Sample {
            successes: 0,
            settled: mutual
        }
    );
    assert_eq!(
        c.rates.download,
        Sample {
            successes: 0,
            settled: mutual
        }
    );
    assert_eq!(c.rates.punch, Default::default());
    assert_eq!(
        (c.invitations, c.target.connected),
        (coordinated, coordinated)
    );
    assert_eq!(c.target.syn_sent, coordinated);
    assert_eq!(c.target.delivered, 0);
}
