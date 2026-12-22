//! 使用独立 libtorrent 进程作为 B。A 和 C 的 µTP 端口仅供出站使用，互相直拨无法成功。
use super::*;
use crate::mse::reference;

fn utp(id: [u8; 20], addr: SocketAddr, accept: bool) -> Arc<BtConfig> {
    let mut cfg = if accept {
        advertised(id, addr, true)
    } else {
        config_for(id, addr, false)
    };
    let endpoint = BtUtp::new(addr, cfg.pex.as_ref().unwrap().peer.clone());
    Arc::get_mut(&mut cfg).unwrap().utp = Some(Arc::new(if accept {
        endpoint.accept_holepunches()
    } else {
        endpoint
    }));
    cfg
}

#[tokio::test]
#[ignore = "依赖 macOS arm64 本机 libtorrent 及 C++ 工具链"]
async fn libtorrent_broker_connects_two_rust_peers_before_any_payload() {
    let (da, db, dc) = (
        tempfile::tempdir().unwrap(),
        tempfile::tempdir().unwrap(),
        tempfile::tempdir().unwrap(),
    );
    fs::write(db.path().join("test.torrent"), single(b"data", 4)).unwrap();
    let binary = reference::compile(db.path());
    let (broker, port) = reference::launch_mode(&binary, db.path(), "bep55", 0).await;
    let endpoint_b = SocketAddr::from(([127, 0, 0, 1], port));
    let mut limits = common::limits();
    limits.attempt_timeout = Duration::from_secs(2);
    limits.inbound = 2;
    let (a, mut c) = (
        open_with_limits(&da, limits).await,
        open_with_limits(&dc, limits).await,
    );
    let (ta, tc, seed) = (server().await, server().await, server().await);
    let target = refuse_direct().await.local_addr().unwrap();
    let cfg = utp(THEIR, target, true);
    let seeder_port = seed.local_addr().unwrap();
    c.listen_bt(seed, cfg.clone(), Arc::new(|a| a.ip().is_loopback()))
        .unwrap();
    let mut uploader = c.add_bt(source(&dc, &tc, false), cfg, false).await.unwrap();
    reply(&tc, &response(&compact(endpoint_b))).await;
    connected(&c, 1).await;
    let mut downloader = a
        .add_bt(
            source(&da, &ta, false),
            utp(OUR, dht::local().into(), false),
            false,
        )
        .await
        .unwrap();
    reply(&ta, &response(&compact(endpoint_b))).await;
    tokio::join!(connected(&a, 2), connected(&c, 2));
    let a_stat = a.management().session().await.unwrap();
    let c_stat = c.management().session().await.unwrap();
    assert_eq!(a_stat.bt_traffic.body.received, 0);
    assert_eq!(a_stat.bt_quality.requests.accepted, 1);
    assert_eq!(a_stat.bt_quality.initiator.connected, 1);
    assert_eq!(c_stat.bt_quality.target.connected, 1);
    drop(broker);
    let hash = tracker::torrent(&[endpoint(&tc)], false).info_hash();
    let mut seeder = TcpStream::connect(seeder_port).await.unwrap();
    seeder.write_all(&handshake(hash, [4; 20])).await.unwrap();
    let mut hello = [0; 68];
    timeout(TIME, seeder.read_exact(&mut hello))
        .await
        .unwrap()
        .unwrap();
    assert_eq!(hello.as_slice(), handshake(hash, THEIR));
    download(&mut seeder).await;
    drop(seeder);
    tokio::join!(finished(&ta), finished(&tc));
    wait(&mut uploader, BtState::Seeding).await;
    wait(&mut downloader, BtState::Seeding).await;
    assert_eq!(fs::read(da.path().join("out")).unwrap(), b"data");
    let stats = a.management().session().await.unwrap();
    assert_eq!(stats.bt_quality.initiator.delivered, 1);
    assert_eq!(stats.bt_traffic.body.received, 4);
    for app in [a, c] {
        app.set_online(false).await.unwrap();
        assert_eq!(
            app.management().session().await.unwrap().network.occupied,
            0
        );
        app.shutdown().await.unwrap();
    }
}
