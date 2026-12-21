//! 独立来源、文件重绑和连接收尾。
use super::*;
use download_kernel::{bt::discovery::Failure, runtime::BtUtp};

#[tokio::test]
async fn hybrid_announces_both_hashes_once_per_network_and_falls_back_when_dht_port_is_busy() {
    let dir = tempfile::tempdir().unwrap();
    let app = open(&dir).await;
    let site = server().await;
    let torrent = hybrid::discovery_torrent(&endpoint(&site));
    let hashes = [
        torrent.info_hash_v1().unwrap(),
        torrent.info_hash_v2().unwrap()[..20].try_into().unwrap(),
    ];
    let entries = torrent
        .files()
        .iter()
        .enumerate()
        .map(|(i, f)| Entry::Selected {
            path: dir.path().join(format!("file-{i}")),
            length: f.length,
            share: true,
        })
        .collect();
    let occupied = tokio::net::UdpSocket::bind(dht::local()).await.unwrap();
    let std::net::SocketAddr::V4(local) = occupied.local_addr().unwrap() else {
        unreachable!()
    };
    let mut approved = dht::settings(Vec::new(), 6881);
    approved.peer_id = OUR;
    let cfg = Arc::new(BtConfig {
        dht: Some(Arc::new(BtDht::new(local, approved))),
        ..settings()
    });
    let mut t = app
        .add_bt(BtSource::Torrent { torrent, entries }, cfg, false)
        .await
        .unwrap();
    for generation in 0..2 {
        if generation == 1 {
            app.network_changed().unwrap();
        }
        let mut found = Vec::new();
        for _ in 0..2 {
            let line = reply(&site, &response(&[])).await;
            assert!(line.contains("event=started") && !line.contains("trackerid="));
            let encoded = line
                .split("info_hash=")
                .nth(1)
                .unwrap()
                .split('&')
                .next()
                .unwrap();
            let hash: Vec<u8> = percent_encoding::percent_decode_str(encoded).collect();
            assert!(hashes.iter().any(|h| h.as_slice() == hash));
            assert!(!found.contains(&hash));
            found.push(hash);
        }
        quiet(&site).await;
    }
    assert!(matches!(t.last_error(), Some(Failure::Dht(_))));
    command(&app, Command::Remove(t.id())).await;
    wait(&mut t, BtState::Removed).await;
    app.shutdown().await.unwrap();
}

#[tokio::test]
async fn share_restart_survives_a_late_stopped_response() {
    let dir = tempfile::tempdir().unwrap();
    let app = open(&dir).await;
    let (site, remote) = (server().await, server().await);
    let mut t = app
        .add_bt(source(&dir, &site, false), Arc::new(settings()), false)
        .await
        .unwrap();
    announce(&site, &remote).await;
    let hash = tracker::torrent(&[endpoint(&site)], false).info_hash();
    let mut s = socket(&remote, hash).await;
    download(&mut s).await;
    finished(&site).await;
    wait(&mut t, BtState::Seeding).await;
    command(&app, Command::Sharing(t.id(), false)).await;
    let (mut late, _) = timeout(TIME, site.accept()).await.unwrap().unwrap();
    assert!(
        timeout(TIME, tracker::head(&mut late))
            .await
            .unwrap()
            .contains("event=stopped")
    );
    command(&app, Command::Sharing(t.id(), true)).await;
    tracker::write_reply(&mut late, &response(&[])).await;
    let started = announce(&site, &remote).await;
    assert!(started.contains("left=0&") && !started.contains("trackerid="));
    wait(&mut t, BtState::Seeding).await;
    let mut s = socket(&remote, hash).await;
    assert_eq!(read(&mut s).await, [5, 0x80]);
    quiet(&site).await;
    let (result, ()) = tokio::join!(app.shutdown(), stopped(&site));
    result.unwrap();
}

#[tokio::test]
async fn pex_introduction_starts_another_peer_while_tracker_is_sleeping() {
    let dir = tempfile::tempdir().unwrap();
    let app = open(&dir).await;
    let (site, intro, remote) = (server().await, server().await, server().await);
    let cfg = Arc::new(BtConfig {
        connection: Config {
            expected_peer: None,
            ..config()
        },
        pex: Some(pex::settings()),
        ..settings()
    });
    let mut task = app
        .add_bt(source(&dir, &site, false), cfg, false)
        .await
        .unwrap();
    announce(&site, &intro).await;
    let hash = tracker::torrent(&[endpoint(&site)], false).info_hash();
    let (mut s, _) = timeout(TIME, intro.accept()).await.unwrap().unwrap();
    let mut buf = [0; 68];
    timeout(TIME, s.read_exact(&mut buf))
        .await
        .unwrap()
        .unwrap();
    assert_eq!(buf.as_slice(), extended(hash, OUR));
    s.write_all(&extended(hash, [3; 20])).await.unwrap();
    assert!(read(&mut s).await.windows(11).any(|w| w == b"6:ut_pexi2e"));
    assert_eq!(read(&mut s).await, [5, 0]);
    pex::report(&mut s, remote.local_addr().unwrap()).await;
    let mut peer = socket(&remote, hash).await;
    download(&mut peer).await;
    finished(&site).await;
    wait(&mut task, BtState::Seeding).await;
    assert_eq!(fs::read(dir.path().join("out")).unwrap(), b"data");
    command(&app, Command::Remove(task.id())).await;
    wait(&mut task, BtState::Removed).await;
    assert_eq!(
        app.management().session().await.unwrap().network.connected,
        0
    );
    app.shutdown().await.unwrap();
}

#[tokio::test]
async fn paused_restart_rejects_changed_files_and_preserves_the_first_verified_piece() {
    let dir = tempfile::tempdir().unwrap();
    let (site, remote) = (server().await, server().await);
    let url = endpoint(&site);
    let data = single(b"abcdefgh", 4);
    let torrent = || {
        Torrent::parse(&encoding::dict(&[
            (b"announce", encoding::bytes(url.as_bytes())),
            (b"info", data[7..data.len() - 1].to_vec()),
        ]))
        .unwrap()
    };
    let src = || BtSource::Torrent {
        torrent: torrent(),
        entries: files(&dir, 8),
    };
    let cfg = Arc::new(settings());
    let app = open(&dir).await;
    let mut t = app.add_bt(src(), cfg.clone(), false).await.unwrap();
    let id = t.id();
    announce(&site, &remote).await;
    let mut s = socket(&remote, torrent().info_hash()).await;
    start(&mut s, 0xc0, 0).await;
    assert_eq!(read(&mut s).await, request(6, 0, 0, 4));
    send(&mut s, &piece(0, 0, b"abcd")).await;
    assert_eq!(read(&mut s).await, [4, 0, 0, 0, 0]);
    assert_eq!(read(&mut s).await, request(6, 1, 0, 4));
    command(&app, Command::Pause(Target::Task(id))).await;
    wait(&mut t, BtState::Paused).await;
    app.shutdown().await.unwrap();
    let app = open(&dir).await;
    assert_eq!(app.bt_state(id).await.unwrap(), BtState::AwaitingSource);
    let mut entries = files(&dir, 8);
    let Entry::Selected { share, .. } = &mut entries[0] else {
        unreachable!()
    };
    *share = false;
    let wrong = BtSource::Torrent {
        torrent: torrent(),
        entries,
    };
    assert!(matches!(
        app.restore_bt(id, wrong, cfg.clone()).await,
        Err(BtError::Kernel(Error::Conflict))
    ));
    let mut t = app.restore_bt(id, src(), cfg.clone()).await.unwrap();
    wait(&mut t, BtState::Paused).await;
    assert!(matches!(
        app.add_bt(src(), Arc::new(settings()), false).await,
        Err(BtError::Kernel(Error::Conflict))
    ));
    quiet(&site).await;
    command(&app, Command::Resume(Target::Task(id))).await;
    assert!(announce(&site, &remote).await.contains("left=4&"));
    let mut s = socket(&remote, torrent().info_hash()).await;
    start(&mut s, 0xc0, 0x80).await;
    assert_eq!(read(&mut s).await, request(6, 1, 0, 4));
    send(&mut s, &piece(1, 0, b"efgh")).await;
    finished(&site).await;
    wait(&mut t, BtState::Seeding).await;
    assert_eq!(fs::read(dir.path().join("out")).unwrap(), b"abcdefgh");
    assert_eq!(
        app.management()
            .limit(Scope::Task(id, Down))
            .await
            .unwrap()
            .usage
            .transferred,
        4
    );
    let (r, ()) = tokio::join!(app.shutdown(), stopped(&site));
    r.unwrap();
}

#[tokio::test]
async fn public_torrent_transfers_over_encrypted_utp_and_stops_on_completion() {
    transfer_utp(false, false).await;
}

#[tokio::test]
async fn tcp_refused_retries_encrypted_utp_with_the_same_tracker_grant() {
    transfer_utp(true, false).await;
}

#[tokio::test]
async fn shared_listener_busy_udp_port_still_allows_outbound_utp_fallback() {
    transfer_utp(true, true).await;
}

async fn transfer_utp(tcp_first: bool, busy_port: bool) {
    let dir = tempfile::tempdir().unwrap();
    let mut app = open(&dir).await;
    let f = Fixture::new().await;
    let data = mse::content();
    let seed = mse::seed(&f, &data).await;
    // TCP 与 UDP 的临时端口池独立。先占住不监听的 TCP 端口，若 UDP 已占用则重新选取。
    let (sender, _tcp) = if tcp_first {
        let mut attempts = 0;
        loop {
            let socket = tokio::net::TcpSocket::new_v4().unwrap();
            socket.bind(dht::local().into()).unwrap();
            let address = socket.local_addr().unwrap();
            let endpoint = download_kernel::bt::UtpEndpoint::bind(
                &f.h,
                address,
                Arc::new(|a| a.ip().is_loopback()),
            )
            .await;
            attempts += 1;
            match endpoint {
                Err(BtError::Io(std::io::ErrorKind::AddrInUse)) if attempts < 8 => continue,
                result => break (result.unwrap(), Some(socket)),
            }
        }
    } else {
        (utp::bind(&f).await, None)
    };
    let site = server().await;
    let raw = single(&data, 16384);
    let torrent = Torrent::parse(&encoding::dict(&[
        (b"announce", encoding::bytes(endpoint(&site).as_bytes())),
        (b"info", raw[7..raw.len() - 1].to_vec()),
    ]))
    .unwrap();
    let mut approved = tracker::settings();
    approved.peer_id = THEIR;
    let cfg = Arc::new(BtConfig {
        connection: Config {
            peer_id: THEIR,
            expected_peer: Some(OUR),
            ..mse::required()
        },
        tracker: Some(Client::new(approved).unwrap()),
        utp: Some(Arc::new(if busy_port {
            BtUtp::after_tcp(dht::local().into(), Arc::new(|a| a.ip().is_loopback()))
                .prefer_port(sender.local_addr().port().try_into().unwrap())
        } else if tcp_first {
            BtUtp::after_tcp(dht::local().into(), Arc::new(|a| a.ip().is_loopback()))
        } else {
            BtUtp::new(dht::local().into(), Arc::new(|a| a.ip().is_loopback()))
        })),
        ..settings()
    });
    if busy_port {
        app.listen_bt_utp(cfg.clone()).await.unwrap();
        assert_eq!(app.bt_utp_addr().await, None);
    }
    let mut task = app
        .add_bt(
            BtSource::Torrent {
                torrent,
                entries: files(&dir, data.len() as u64),
            },
            cfg,
            true,
        )
        .await
        .unwrap();
    command(
        &app,
        Command::Policy(task.id(), SharePolicy::StopOnCompletion),
    )
    .await;
    command(&app, Command::Resume(Target::Task(task.id()))).await;
    let first = reply(&site, &response(&compact(sender.local_addr()))).await;
    assert!(first.contains("event=started"));
    let (_, sent) = tokio::join!(
        async {
            finished(&site).await;
            stopped(&site).await;
        },
        seed.accept_utp(&sender, mse::required(), Instant::now() + TIME)
    );
    sent.unwrap();
    wait(&mut task, BtState::Completed).await;
    assert_eq!(fs::read(dir.path().join("out")).unwrap(), data);
    app.shutdown().await.unwrap();
    sender.shutdown().await;
    f.close().await;
}

#[tokio::test]
async fn denied_tracker_does_not_dial_or_lose_failure_diagnostics() {
    let dir = tempfile::tempdir().unwrap();
    let app = open(&dir).await;
    let site = server().await;
    let mut denied = tracker::settings();
    denied.tracker = Arc::new(|_, _| false);
    let config = Arc::new(BtConfig {
        tracker: Some(Client::new(denied).unwrap()),
        ..settings()
    });
    let mut t = app
        .add_bt(source(&dir, &site, true), config, false)
        .await
        .unwrap();
    let id = t.id();
    let expected = BtState::Failed(Failure::Tracker(
        download_kernel::bt::tracker::Failure::Untrusted,
    ));
    wait(&mut t, expected).await;
    quiet(&site).await;
    assert_eq!(app.bt_state(id).await.unwrap(), expected);
    let mut t = app
        .restore_bt(id, source(&dir, &site, true), Arc::new(settings()))
        .await
        .unwrap();
    assert!(reply(&site, &response(&[])).await.contains("event=started"));
    command(&app, Command::Remove(id)).await;
    wait(&mut t, BtState::Removed).await;
    app.shutdown().await.unwrap();
}

#[tokio::test]
async fn shared_listener_accepts_encrypted_seed_and_rejects_plain_when_required() {
    incoming_seed(false).await;
}

#[tokio::test]
async fn shared_listener_routes_encrypted_utp_and_releases_port() {
    incoming_seed(true).await;
}

async fn incoming_seed(via_utp: bool) {
    let dir = tempfile::tempdir().unwrap();
    let mut app = open(&dir).await;
    let f = Fixture::new().await;
    let data = mse::content();
    let seed = mse::seed(&f, &data).await;
    let (listener, site) = (server().await, server().await);
    let addr = listener.local_addr().unwrap();
    let raw = single(&data, 16384);
    let torrent = Torrent::parse(&encoding::dict(&[
        (b"announce", encoding::bytes(endpoint(&site).as_bytes())),
        (b"info", raw[7..raw.len() - 1].to_vec()),
    ]))
    .unwrap();
    let hash = torrent.info_hash();
    let mut approved = tracker::settings();
    approved.peer_id = THEIR;
    let cfg = Arc::new(BtConfig {
        connection: Config {
            peer_id: THEIR,
            expected_peer: Some(OUR),
            ..mse::required()
        },
        tracker: Some(Client::new(approved).unwrap()),
        utp: Some(Arc::new(BtUtp::after_tcp(
            dht::local().into(),
            Arc::new(|a| a.ip().is_loopback()),
        ))),
        ..settings()
    });
    app.listen_bt(
        listener,
        cfg.clone(),
        Arc::new(|addr| addr.ip().is_loopback()),
    )
    .unwrap();
    assert_eq!(app.bt_utp_addr().await, None);
    if via_utp {
        app.listen_bt_utp(cfg.clone()).await.unwrap();
        assert_eq!(app.listen_bt_utp(cfg.clone()).await, Err(Error::Conflict));
    }
    let mut task = app
        .add_bt(
            BtSource::Torrent {
                torrent,
                entries: files(&dir, data.len() as u64),
            },
            cfg,
            false,
        )
        .await
        .unwrap();
    assert!(reply(&site, &response(&[])).await.contains("event=started"));
    wait(&mut task, BtState::Downloading).await;
    let mut bad = TcpStream::connect(addr).await.unwrap();
    bad.write_all(&handshake(hash, OUR)).await.unwrap();
    assert!(timeout(TIME, bad.read_u8()).await.unwrap().is_err());
    let udp = app.bt_utp_addr().await;
    let sender = utp::bind(&f).await;
    let peer = if let Some(addr) = udp {
        let sender = sender.clone();
        tokio::spawn(async move {
            seed.connect_utp(
                &sender,
                addr,
                Swarm::V1,
                mse::required(),
                Instant::now() + TIME,
            )
            .await
        })
    } else {
        assert_eq!(udp, None);
        tokio::spawn(async move {
            seed.connect(addr, mse::required(), Instant::now() + TIME)
                .await
        })
    };
    finished(&site).await;
    wait(&mut task, BtState::Seeding).await;
    assert_eq!(fs::read(dir.path().join("out")).unwrap(), data);
    use download_kernel::network::Path;
    let connections = app.management().connections(task.id()).await.unwrap();
    assert_eq!(connections.len(), 1);
    assert!(connections[0].inbound);
    assert_eq!(
        connections[0].path,
        if via_utp { Path::Utp } else { Path::Tcp }
    );
    let (result, ()) = tokio::join!(app.shutdown(), stopped(&site));
    result.unwrap();
    if let Some(udp) = udp {
        let _rebound = tokio::net::UdpSocket::bind(udp).await.unwrap();
    }
    sender.shutdown().await;
    let _ = timeout(Duration::from_secs(1), peer)
        .await
        .unwrap()
        .unwrap();
    f.close().await;
}

#[tokio::test]
async fn shared_listener_utp_half_open_tracks_pause_resume_and_network_epoch() {
    use tokio::net::UdpSocket;
    async fn syn(peer: &UdpSocket, addr: std::net::SocketAddr, id: u8, answer: bool) {
        let mut raw = [0u8; 20];
        raw[0] = 0x41;
        raw[3] = id;
        raw[14] = 16;
        raw[17] = 1;
        peer.send_to(&raw, addr).await.unwrap();
        let mut buf = [0u8; 128];
        if answer {
            let (n, remote) = timeout(TIME, peer.recv_from(&mut buf))
                .await
                .unwrap()
                .unwrap();
            assert_eq!(
                (n, remote, buf[0], buf[3], buf[19]),
                (20, addr, 0x21, id, 1)
            );
        } else {
            assert!(
                timeout(Duration::from_millis(75), peer.recv_from(&mut buf))
                    .await
                    .is_err()
            );
        }
    }

    let dir = tempfile::tempdir().unwrap();
    let mut app = open(&dir).await;
    let peer = UdpSocket::bind(dht::local()).await.unwrap();
    let site = server().await;
    let cfg = Arc::new(BtConfig {
        utp: Some(Arc::new(BtUtp::after_tcp(
            dht::local().into(),
            Arc::new(|a| a.ip().is_loopback()),
        ))),
        ..settings()
    });
    app.listen_bt_utp(cfg.clone()).await.unwrap();
    let addr = app.bt_utp_addr().await.unwrap();
    // 尚未绑定公开任务时连 SYN 也不回应。
    syn(&peer, addr, 10, false).await;
    let mut task = app
        .add_bt(source(&dir, &site, false), cfg, false)
        .await
        .unwrap();
    assert!(reply(&site, &response(&[])).await.contains("event=started"));
    wait(&mut task, BtState::Downloading).await;
    syn(&peer, addr, 11, true).await;
    command(&app, Command::Pause(Target::Protocol(Protocol::Ed2k))).await;
    let stats = app.management().session().await.unwrap().network;
    assert_eq!((stats.inbound, stats.streams), (1, 0));
    let target = Target::Protocol(Protocol::Bt);
    command(&app, Command::Pause(target)).await;
    wait(&mut task, BtState::Paused).await;
    assert_eq!(app.management().session().await.unwrap().network.inbound, 0);
    syn(&peer, addr, 12, false).await;
    command(&app, Command::Resume(target)).await;
    wait(&mut task, BtState::Downloading).await;
    syn(&peer, addr, 13, true).await;
    app.set_online(false).await.unwrap();
    wait(&mut task, BtState::Offline).await;
    assert_eq!(app.bt_utp_addr().await, None);
    assert_eq!(app.management().session().await.unwrap().network.inbound, 0);
    app.set_online(true).await.unwrap();
    for id in [14, 15] {
        if id == 15 {
            app.network_changed().unwrap();
        }
        assert!(reply(&site, &response(&[])).await.contains("event=started"));
        wait(&mut task, BtState::Downloading).await;
        let rebound = timeout(TIME, async {
            loop {
                if let Some(addr) = app.bt_utp_addr().await {
                    break addr;
                }
                tokio::task::yield_now().await;
            }
        })
        .await
        .unwrap();
        syn(&peer, rebound, id, true).await;
        assert_eq!(app.management().session().await.unwrap().network.inbound, 1);
    }
    let (result, ()) = tokio::join!(app.shutdown(), stopped(&site));
    result.unwrap();
}
