//! 两端使用独立内核和共享 UDP 端口。测试端 B 只传控制帧，不能为 A 提供正文。
use super::*;
#[path = "three_peers.rs"]
mod three_peers;
use crate::encoding::{bytes, dict};
use download_kernel::runtime::BtUtp;
use std::net::SocketAddr;
use tokio::net::UdpSocket;

fn config_for(id: [u8; 20], local: SocketAddr, accept: bool) -> Arc<BtConfig> {
    let mut exchange = pex::settings();
    exchange.peer_id = id;
    exchange.port = None;
    let port = BtUtp::after_tcp(local, exchange.peer.clone());
    let tracker = download_kernel::bt::tracker::Settings {
        peer_id: id,
        ..tracker::settings()
    };
    Arc::new(BtConfig {
        connection: Config {
            peer_id: id,
            expected_peer: None,
            idle_timeout: TIME * 4,
            ..config()
        },
        pex: Some(exchange),
        tracker: Some(Client::new(tracker).unwrap()),
        utp: Some(Arc::new(if accept {
            port.accept_holepunches()
        } else {
            port
        })),
        session_timeout: TIME * 4,
        ..settings()
    })
}

// 从 TCP 空闲端口中选一个同号的 UDP 端口。及时释放 TCP 绑定，
// macOS 对已绑定但没有监听的套接字可能要等多轮 SYN 重传才返回失败。
async fn refuse_direct() -> UdpSocket {
    for _ in 0..8 {
        let tcp = tokio::net::TcpSocket::new_v4().unwrap();
        tcp.bind(dht::local().into()).unwrap();
        match UdpSocket::bind(tcp.local_addr().unwrap()).await {
            Ok(udp) => return udp,
            Err(e) if e.kind() == io::ErrorKind::AddrInUse => continue,
            Err(e) => panic!("bind UDP: {e}"),
        }
    }
    panic!("no free TCP/UDP port pair");
}

async fn hub(listener: &TcpListener, hash: [u8; 20], id: [u8; 20]) -> TcpStream {
    let (mut conn, _) = timeout(TIME, listener.accept()).await.unwrap().unwrap();
    conn.set_nodelay(true).unwrap();
    let mut hello = [0u8; 68];
    timeout(TIME, conn.read_exact(&mut hello))
        .await
        .unwrap()
        .unwrap();
    assert_eq!(&hello[..], extended(hash, id));
    conn.write_all(&extended(hash, [3; 20])).await.unwrap();
    let frame = read(&mut conn).await;
    assert!(!frame.windows(4).any(|w| w == b"1:pi"));
    assert!(frame.windows(18).any(|w| w == b"12:ut_holepunchi3e"));
    assert_eq!(read(&mut conn).await[0], 5);
    send(&mut conn, b"\x14\0d1:md12:ut_holepunchi13e6:ut_pexi9eee").await;
    conn
}

fn notification(addr: SocketAddr) -> Vec<u8> {
    [vec![20, 3, 1, 0], compact(addr), vec![0; 4]].concat()
}

async fn introduce(a: &mut TcpStream, blocked: &UdpSocket) -> SocketAddr {
    let target = blocked.local_addr().unwrap();
    let report = dict(&[
        (b"added", bytes(&compact(target))),
        (b"added.f", bytes(&[8])),
    ]);
    send(a, &[vec![20, 2], report].concat()).await;
    // TCP 没有监听者。模拟直接 µTP 被拒，保留 A 的实际端口供随后协调使用。
    let mut packet = [0; 64];
    let (n, initiator) = timeout(TIME, blocked.recv_from(&mut packet))
        .await
        .unwrap()
        .unwrap();
    assert_eq!(packet[0], 0x41);
    packet[0] = 0x31;
    blocked.send_to(&packet[..n], initiator).await.unwrap();
    assert_eq!(
        read(a).await,
        [vec![20, 13, 0, 0], compact(target), vec![0; 4]].concat()
    );
    initiator
}

async fn initiator(app: &Runtime, dir: &TempDir, site: &TcpListener) -> (BtTask, TcpStream) {
    let intro = server().await;
    let task = app
        .add_bt(
            source(dir, site, false),
            config_for(OUR, dht::local().into(), false),
            false,
        )
        .await
        .unwrap();
    announce(site, &intro).await;
    let hash = tracker::torrent(&[endpoint(site)], false).info_hash();
    (task, hub(&intro, hash, OUR).await)
}

#[tokio::test]
async fn rendezvous_after_both_direct_paths_fail_transfers_from_c() {
    let dir_a = tempfile::tempdir().unwrap();
    let dir_c = tempfile::tempdir().unwrap();
    let (a, c) = (open(&dir_a).await, open(&dir_c).await);
    let (site_a, site_c, from_c, seed) = (
        server().await,
        server().await,
        server().await,
        server().await,
    );
    let blocked = refuse_direct().await;
    let target = blocked.local_addr().unwrap();
    let mut uploader = c
        .add_bt(
            source(&dir_c, &site_c, false),
            config_for(THEIR, target, true),
            false,
        )
        .await
        .unwrap();
    let mut list = compact(from_c.local_addr().unwrap());
    list.extend(compact(seed.local_addr().unwrap()));
    reply(&site_c, &response(&list)).await;
    let hash = tracker::torrent(&[endpoint(&site_c)], false).info_hash();
    let mut b_to_c = hub(&from_c, hash, THEIR).await;
    let (mut seeder, _) = timeout(TIME, seed.accept()).await.unwrap().unwrap();
    let mut hello = [0; 68];
    timeout(TIME, seeder.read_exact(&mut hello))
        .await
        .unwrap()
        .unwrap();
    seeder.write_all(&handshake(hash, [4; 20])).await.unwrap();
    download(&mut seeder).await;
    finished(&site_c).await;
    wait(&mut uploader, BtState::Seeding).await;
    drop(seeder);
    let (mut downloader, mut b_to_a) = initiator(&a, &dir_a, &site_a).await;
    let origin = introduce(&mut b_to_a, &blocked).await;
    drop(blocked);
    // 两端均没有通用入站监听。协调只允许此次 CONNECT 指定的精确地址。
    let left = notification(target);
    let right = notification(origin);
    tokio::join!(send(&mut b_to_a, &left), send(&mut b_to_c, &right));
    finished(&site_a).await;
    wait(&mut downloader, BtState::Seeding).await;
    assert_eq!(fs::read(dir_a.path().join("out")).unwrap(), b"data");
    let left = a.management().session().await.unwrap();
    let right = c.management().session().await.unwrap();
    assert_eq!(left.bt_traffic.body.received, 4);
    assert_eq!(right.bt_traffic.body.sent, 4);
    assert!(left.bt_traffic.peer_utp.received > 4 && right.bt_traffic.peer_utp.sent > 4);
    for app in [a, c] {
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

#[tokio::test]
async fn default_declines_unrequested_mismatched_and_late_connect() {
    let dir = tempfile::tempdir().unwrap();
    let app = open(&dir).await;
    let site = server().await;
    let (mut task, mut b) = initiator(&app, &dir, &site).await;
    let target = refuse_direct().await;
    let other = UdpSocket::bind(dht::local()).await.unwrap();
    let unsolicited = notification(other.local_addr().unwrap());
    send(&mut b, &unsolicited).await;
    introduce(&mut b, &target).await;
    send(&mut b, &unsolicited).await;
    command(&app, Command::Pause(Target::Task(task.id()))).await;
    wait(&mut task, BtState::Paused).await;
    command(&app, Command::Resume(Target::Task(task.id()))).await;
    wait(&mut task, BtState::Downloading).await;
    send(&mut b, &notification(target.local_addr().unwrap())).await;
    for s in [other, target] {
        assert!(
            timeout(Duration::from_millis(150), s.recv(&mut [0; 64]))
                .await
                .is_err()
        );
    }
    app.set_online(false).await.unwrap();
    app.shutdown().await.unwrap();
}

#[tokio::test]
async fn occupied_inbound_port_never_announces_the_requested_or_temporary_port() {
    let dir = tempfile::tempdir().unwrap();
    let mut app = open(&dir).await;
    let (site, intro) = (server().await, server().await);
    let busy = UdpSocket::bind(dht::local()).await.unwrap();
    let port = busy.local_addr().unwrap().port().try_into().unwrap();
    let mut cfg = config_for(OUR, dht::local().into(), true);
    let config = Arc::get_mut(&mut cfg).unwrap();
    config.pex.as_mut().unwrap().port = Some(port);
    let utp = Arc::try_unwrap(config.utp.take().unwrap()).ok().unwrap();
    config.utp = Some(Arc::new(utp.prefer_port(port)));
    app.listen_bt_utp(cfg.clone()).await.unwrap();
    assert_eq!(app.bt_utp_addr().await, None);
    let _task = app
        .add_bt(source(&dir, &site, false), cfg, false)
        .await
        .unwrap();
    announce(&site, &intro).await;
    let hash = tracker::torrent(&[endpoint(&site)], false).info_hash();
    // hub 检查扩展握手仍支持主动会合，但未声明错误的监听端口。
    let _b = hub(&intro, hash, OUR).await;
    app.set_online(false).await.unwrap();
    app.shutdown().await.unwrap();
}
