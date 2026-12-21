//! A、B、C 使用三个独立内核。B 离线以后才让 C 获得数据，杜绝由 B 提供正文的假阳性。
use super::*;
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
    three_peers(false).await;
}

#[tokio::test]
async fn coordinated_utp_keeps_downloading_when_b_goes_offline() {
    three_peers(true).await;
}

async fn three_peers(coordinated: bool) {
    let (da, db, dc) = (
        tempfile::tempdir().unwrap(),
        tempfile::tempdir().unwrap(),
        tempfile::tempdir().unwrap(),
    );
    let (a, mut b, mut c) = (open(&da).await, open(&db).await, open(&dc).await);
    let (ta, tb, tc) = (server().await, server().await, server().await);
    let (listener, seed) = (server().await, server().await);
    let broker = listener.local_addr().unwrap();
    let direct = server().await;
    let blocked = refuse_direct().await;
    let reserved = UdpSocket::bind(dht::local()).await.unwrap();
    let origin = reserved.local_addr().unwrap();
    let target = if coordinated {
        blocked.local_addr().unwrap()
    } else {
        direct.local_addr().unwrap()
    };
    // B 先只向 A 公开 C。A 的直接 µTP SYN 到达后才允许 B 向 C 公开 A。
    let reveal_a = Arc::new(AtomicBool::new(false));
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

    drop(reserved);
    let mut downloader = a
        .add_bt(
            source(&da, &ta, false),
            advertised(OUR, origin, false),
            false,
        )
        .await
        .unwrap();
    reply(&ta, &response(&compact(broker))).await;
    if coordinated {
        let mut packet = [0; 64];
        let (n, addr) = timeout(TIME, blocked.recv_from(&mut packet))
            .await
            .unwrap()
            .unwrap();
        assert_eq!((packet[0], addr), (0x41, origin));
        reveal_a.store(true, Ordering::SeqCst);
        packet[0] = 0x31;
        blocked.send_to(&packet[..n], addr).await.unwrap();
    }
    drop(blocked);
    tokio::join!(connected(&a, 2), connected(&b, 2), connected(&c, 3));
    let before = b.management().session().await.unwrap();
    assert_eq!(before.bt_traffic.body.sent, 0);
    b.set_online(false).await.unwrap();
    tokio::join!(connected(&a, 1), connected(&c, 2));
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
