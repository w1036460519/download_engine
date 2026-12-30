//! 独立来源、文件重绑和连接收尾。
use super::*;
use download_kernel::{bt::discovery::Failure, runtime::BtUtp};

#[tokio::test]
async fn hybrid_announces_selected_hash_once_per_network_and_falls_back_when_dht_port_is_busy() {
    let dir = tempfile::tempdir().unwrap();
    let app = open(&dir).await;
    let site = server().await;
    let torrent = hybrid::discovery_torrent(&endpoint(&site));
    let hashes = [torrent.identity().sha1().unwrap()];
    let entries = torrent
        .files()
        .iter()
        .enumerate()
        .map(|(i, f)| {
            if f.padding {
                Entry::Padding(f.length)
            } else {
                Entry::Selected {
                    path: dir.path().join(format!("file-{i}")),
                    length: f.length,
                    share: true,
                }
            }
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
        for _ in &hashes {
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
    assert_eq!(buf.as_slice(), advertised(hash, OUR));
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
    // 暂停前没有发 stopped，恢复后仍须遵守站点先前的通告间隔。
    quiet(&site).await;
    advance_peer_clock(61).await;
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
    transfer_utp(false, false, false).await;
}

#[tokio::test]
async fn tcp_refused_retries_encrypted_utp_with_the_same_tracker_grant() {
    transfer_utp(true, false, false).await;
}

#[tokio::test]
async fn shared_listener_busy_udp_port_still_allows_outbound_utp_fallback() {
    transfer_utp(true, true, false).await;
}

#[tokio::test]
async fn dual_stack_tcp_failure_retries_encrypted_utp_over_ipv6() {
    transfer_utp(true, false, true).await;
}

fn dual_stack() -> BtUtp {
    BtUtp::after_tcp_dual_stack(
        dht::local(),
        "[::1]:0".parse().unwrap(),
        Arc::new(|a| a.ip().is_loopback()),
    )
}

async fn transfer_utp(tcp_first: bool, busy_port: bool, v6: bool) {
    let dir = tempfile::tempdir().unwrap();
    // 未监听的 TCP 端口可能静默丢包。单次拨号时限须为 µTP 回退留出会话时间。
    let mut limits = common::limits();
    limits.inbound = 4;
    limits.attempt_timeout = Duration::from_secs(3);
    let mut app = open_with_limits(&dir, limits).await;
    let f = Fixture::new().await;
    let data = mse::content();
    let seed = mse::seed(&f, &data).await;
    // TCP 与 UDP 的临时端口池独立。先占住不监听的 TCP 端口，若 UDP 已占用则重新选取。
    let (sender, _tcp) = if tcp_first {
        let mut attempts = 0;
        loop {
            let socket = if v6 {
                tokio::net::TcpSocket::new_v6()
            } else {
                tokio::net::TcpSocket::new_v4()
            }
            .unwrap();
            socket
                .bind(if v6 {
                    "[::1]:0".parse().unwrap()
                } else {
                    dht::local().into()
                })
                .unwrap();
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
        } else if v6 {
            dual_stack()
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
    let body = match sender.local_addr() {
        std::net::SocketAddr::V4(_) => response(&compact(sender.local_addr())),
        std::net::SocketAddr::V6(addr) => {
            let peer = [addr.ip().octets().as_slice(), &addr.port().to_be_bytes()].concat();
            encoding::dict(&[
                (b"interval", encoding::int(1)),
                (b"peers", encoding::bytes(&[])),
                (b"peers6", encoding::bytes(&peer)),
                (b"tracker id", encoding::bytes(b"A+&")),
            ])
        }
    };
    let first = reply(&site, &body).await;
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
async fn failed_p2p_bt_denied_tracker_preserves_diagnostics_until_reauthorized() {
    use std::sync::atomic::{AtomicBool, Ordering};

    let dir = tempfile::tempdir().unwrap();
    let app = open(&dir).await;
    let site = server().await;
    let granted = Arc::new(AtomicBool::new(false));
    let allowed = granted.clone();
    let mut denied = tracker::settings();
    denied.tracker = Arc::new(move |_, _| allowed.load(Ordering::Relaxed));
    let config = Arc::new(BtConfig {
        tracker: Some(Client::new(denied).unwrap()),
        ..settings()
    });
    let mut events = app.task_events();
    let mut t = app
        .add_bt(source(&dir, &site, true), config.clone(), false)
        .await
        .unwrap();
    let id = t.id();
    let expected = BtState::Failed(Failure::Tracker(
        download_kernel::bt::tracker::Failure::Untrusted,
    ));
    // 驱动失败时已经退出，宿主不依赖下一次命令或轮询才能看到终态。
    timeout(TIME, async {
        loop {
            events.changed().await.unwrap();
            if app.bt_state(id).await.unwrap() == expected {
                break;
            }
        }
    })
    .await
    .unwrap();
    wait(&mut t, expected).await;
    quiet(&site).await;
    // 仅解除暂停不会重建已退出的驱动，错误的来源也不能清除失败信息。
    granted.store(true, Ordering::Relaxed);
    command(&app, Command::Resume(Target::Task(id))).await;
    assert!(matches!(
        app.restore_bt(id, source(&dir, &site, false), config.clone())
            .await,
        Err(BtError::Kernel(Error::Conflict))
    ));
    assert_eq!(app.bt_state(id).await.unwrap(), expected);
    assert_eq!(app.failed_p2p_tasks().await.unwrap(), [id].into());
    command(&app, Command::Pause(Target::Task(id))).await;
    let mut t = app
        .restore_bt(id, source(&dir, &site, true), config.clone())
        .await
        .unwrap();
    assert_eq!(t.id(), id);
    wait(&mut t, BtState::Paused).await;
    assert!(app.failed_p2p_tasks().await.unwrap().is_empty());
    // 重复授权应复用同一驱动，两份观察者同时收到状态，Tracker 仅收到一次通告。
    let mut again = app
        .restore_bt(id, source(&dir, &site, true), config)
        .await
        .unwrap();
    quiet(&site).await;
    command(&app, Command::Resume(Target::Task(id))).await;
    assert!(reply(&site, &response(&[])).await.contains("event=started"));
    wait(&mut t, BtState::Downloading).await;
    wait(&mut again, BtState::Downloading).await;
    assert_eq!(app.management().task_ids().await.unwrap(), vec![id]);
    quiet(&site).await;
    command(&app, Command::Remove(id)).await;
    wait(&mut t, BtState::Removed).await;
    app.shutdown().await.unwrap();
}

#[tokio::test]
async fn shared_listener_accepts_encrypted_seed_and_rejects_plain_when_required() {
    incoming_seed(false, None).await;
}

#[tokio::test]
async fn shared_listener_routes_encrypted_utp_and_releases_port() {
    incoming_seed(true, None).await;
}

#[tokio::test]
async fn dual_stack_accepts_ipv6_when_ipv4_listener_is_busy() {
    let busy = tokio::net::UdpSocket::bind(dht::local()).await.unwrap();
    incoming_seed(true, Some(busy.local_addr().unwrap().port())).await;
}

async fn incoming_seed(via_utp: bool, busy_v4: Option<u16>) {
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
        utp: Some(Arc::new(match busy_v4 {
            Some(port) => dual_stack().prefer_port(port.try_into().unwrap()),
            None => BtUtp::after_tcp(dht::local().into(), Arc::new(|a| a.ip().is_loopback())),
        })),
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
    let sender = if let Some(port) = busy_v4 {
        assert_eq!(udp, Some((std::net::Ipv6Addr::LOCALHOST, port).into()));
        download_kernel::bt::UtpEndpoint::bind(
            &f.h,
            "[::1]:0".parse().unwrap(),
            Arc::new(|a| a.ip().is_loopback()),
        )
        .await
        .unwrap()
    } else {
        utp::bind(&f).await
    };
    let peer = if let Some(addr) = udp {
        let sender = sender.clone();
        tokio::spawn(async move {
            seed.connect_utp(&sender, addr, mse::required(), Instant::now() + TIME)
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
    // 协议暂停拒绝新入站，已经完成 MSE 握手的连接继续由原会话持有。
    let target = Target::Protocol(Protocol::Bt);
    command(&app, Command::Pause(target)).await;
    wait(&mut task, BtState::Paused).await;
    quiet(&site).await;
    let retained = app.management().connections(task.id()).await.unwrap();
    assert_eq!(retained.len(), 1);
    assert_eq!(retained[0].id, connections[0].id);
    command(&app, Command::Resume(target)).await;
    wait(&mut task, BtState::Seeding).await;
    let resumed = app.management().connections(task.id()).await.unwrap();
    assert_eq!(resumed.len(), 1);
    assert_eq!(resumed[0].id, connections[0].id);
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

#[tokio::test]
async fn disabled_completed_announces_keep_upload_alive_and_can_restart() {
    let dir = tempfile::tempdir().unwrap();
    let app = open(&dir).await;
    let (site, remote) = (server().await, server().await);
    let mut t = app
        .add_bt_with_announce(
            source(&dir, &site, false),
            Arc::new(settings()),
            false,
            false,
        )
        .await
        .unwrap();
    announce(&site, &remote).await;
    let hash = tracker::torrent(&[endpoint(&site)], false).info_hash();
    let mut peer = socket(&remote, hash).await;
    download(&mut peer).await;
    finished(&site).await;
    stopped(&site).await;
    wait(&mut t, BtState::Seeding).await;
    send(&mut peer, &[2]).await;
    assert_eq!(read(&mut peer).await, [1]);
    send(&mut peer, &request(6, 0, 0, 4)).await;
    assert_eq!(read(&mut peer).await, piece(0, 0, b"data"));
    quiet(&site).await;
    app.update_bt_trackers(t.id(), vec![], Some(true))
        .await
        .unwrap();
    let line = announce(&site, &remote).await;
    assert!(line.contains("event=started") && line.contains("left=0&"));
    // 服务端写完响应时，引擎可能还没有确认新会话。
    timeout(TIME, async {
        while app
            .management()
            .session()
            .await
            .unwrap()
            .network
            .discoveries
            > 0
        {
            tokio::task::yield_now().await;
        }
    })
    .await
    .unwrap();
    let (result, ()) = tokio::join!(app.shutdown(), stopped(&site));
    result.unwrap();
}

#[tokio::test]
async fn first_tracker_is_persisted_before_resume_for_each_authorized_swarm() {
    for case in ["torrent", "magnet", "dual"] {
        let dir = tempfile::tempdir().unwrap();
        let site = server().await;
        let cfg = Arc::new(settings());
        let source = || {
            if case == "torrent" {
                return BtSource::Torrent {
                    torrent: Torrent::parse(&single(b"data", 4)).unwrap(),
                    entries: files(&dir, 4),
                };
            }
            let mut uri = format!("magnet:?xt=urn:btmh:1220{}", "ab".repeat(32));
            if case == "dual" {
                uri.push_str(&format!("&xt=urn:btih:{}", "cd".repeat(20)));
            }
            BtSource::PublicMagnet {
                magnet: Magnet::parse(&uri).unwrap(),
                directory: dir.path().into(),
            }
        };
        let app = open(&dir).await;
        let mut t = app.add_bt(source(), cfg.clone(), true).await.unwrap();
        let id = t.id();
        wait(&mut t, BtState::Paused).await;
        let url = endpoint(&site);
        let update = app
            .update_bt_trackers(id, vec![url.clone(), url], None)
            .await
            .unwrap();
        assert_eq!((update.added, update.duplicated, update.total), (1, 1, 1));
        app.shutdown().await.unwrap();
        let paused = tracker_resume::snapshot(&dir, id);
        let states = paused["trackers"][0]["announces"].as_array().unwrap();
        assert_eq!(states.len(), 1);
        for status in states {
            assert!(status.get("swarm").is_none());
            assert_eq!(status["state"], "unchecked");
            assert_eq!(status["attempted"], false);
            assert!(status["next_at_ms"].is_null());
        }
        let app = open(&dir).await;
        let mut restored = app.restore_bt(id, source(), cfg).await.unwrap();
        wait(&mut restored, BtState::Paused).await;
        assert_eq!(app.task_connection_count(id), 0);
        quiet(&site).await;
        command(&app, Command::Resume(Target::Task(id))).await;
        for _ in 0..1 {
            assert!(reply(&site, &response(&[])).await.contains("event=started"));
        }
        app.set_online(false).await.unwrap();
        app.shutdown().await.unwrap();
    }
}

#[tokio::test]
async fn tracker_increment_is_idempotent_wakes_waiter_and_restores_policy_and_backoff() {
    let dir = tempfile::tempdir().unwrap();
    let app = open(&dir).await;
    let (site, extra) = (server().await, server().await);
    let cfg = Arc::new(settings());
    let t = app
        .add_bt(source(&dir, &site, false), cfg.clone(), false)
        .await
        .unwrap();
    let id = t.id();
    reply(&site, &response(&[])).await;
    let r = app
        .update_bt_trackers(
            id,
            vec![
                endpoint(&site),
                endpoint(&extra),
                endpoint(&extra),
                "bad".into(),
            ],
            Some(false),
        )
        .await
        .unwrap();
    assert_eq!((r.added, r.duplicated, r.invalid, r.total), (1, 2, 1, 2));
    reply(&extra, b"d14:failure reason6:secrete").await;
    timeout(TIME, async {
        while app
            .management()
            .session()
            .await
            .unwrap()
            .network
            .discoveries
            > 0
        {
            tokio::task::yield_now().await;
        }
    })
    .await
    .unwrap();
    let r = app
        .update_bt_trackers(id, vec![endpoint(&extra)], None)
        .await
        .unwrap();
    assert_eq!((r.added, r.duplicated), (0, 1));
    quiet(&extra).await;
    let (res, ()) = tokio::join!(app.shutdown(), stopped(&site));
    res.unwrap();
    let saved = tracker_resume::snapshot(&dir, id);
    let row = &saved["trackers"][1]["announces"][0];
    assert_eq!(row["consecutive_failures"], 1);
    assert_eq!(row["attempted"], true);
    assert!(row["next_at_ms"].is_u64());
    let app = open(&dir).await;
    app.restore_bt(id, source(&dir, &site, false), cfg)
        .await
        .unwrap();
    let r = app.update_bt_trackers(id, vec![], None).await.unwrap();
    assert!(!r.announce_after_complete);
    assert_eq!(r.total, 2);
    reply(&site, &response(&[])).await;
    quiet(&extra).await;
    let (res, ()) = tokio::join!(app.shutdown(), stopped(&site));
    res.unwrap();
}

/// 两个连接分别领取一个块，快节点能在慢节点响应前拿到剩余所有块。
#[tokio::test]
async fn out_of_order_blocks_release_their_windows_before_the_first_block_arrives() {
    const BLOCK: usize = 16 * 1024;
    let dir = tempfile::tempdir().unwrap();
    let mut config = runtime_config(common::limits());
    config.controller.windows.bytes = 2 * BLOCK;
    let app = Runtime::open_trial(config, dir.path()).await.unwrap();
    let (site, remote) = (server().await, server().await);
    let payload = [
        vec![1; BLOCK],
        vec![2; BLOCK],
        vec![3; BLOCK],
        vec![4; BLOCK],
    ]
    .concat();
    let torrent =
        tracker::metainfo_with_trackers(&[endpoint(&site)], false, single(&payload, payload.len()));
    let hash = torrent.info_hash();
    let source = BtSource::Torrent {
        torrent,
        entries: files(&dir, payload.len() as u64),
    };
    let mut cfg = settings();
    cfg.connection.expected_peer = None;
    let mut task = app.add_bt(source, Arc::new(cfg), false).await.unwrap();
    let second = server().await;
    let mut addrs = compact(remote.local_addr().unwrap());
    addrs.extend(compact(second.local_addr().unwrap()));
    reply(&site, &response(&addrs)).await;
    let mut slow = socket(&remote, hash).await;
    start(&mut slow, 0x80, 0).await;
    assert_eq!(read(&mut slow).await, request(6, 0, 0, BLOCK as u32));
    let (mut s, _) = timeout(TIME, second.accept()).await.unwrap().unwrap();
    s.read_exact(&mut [0; 68]).await.unwrap();
    s.write_all(&handshake(hash, [4; 20])).await.unwrap();
    start(&mut s, 0x80, 0).await;
    let out = dir.path().join("out");
    for i in 1..4 {
        let offset = i * BLOCK;
        assert_eq!(
            read(&mut s).await,
            request(6, 0, offset as u32, BLOCK as u32)
        );
        if i > 1 {
            // 以新请求作为收块完成的同步点，首块仍未返回，不能提前发布 HAVE。
            let bytes = fs::read(&out).unwrap();
            assert_eq!(&bytes[BLOCK..], &payload[BLOCK..offset]);
            let partial = app.management().snapshot(task.id()).await.unwrap().task;
            assert_eq!(partial.written, (offset - BLOCK) as u64);
            assert_eq!(partial.download, Download::Active);
            assert_eq!(
                (partial.verified, partial.recoverable, partial.shareable),
                (0, 0, 0)
            );
        }
        send(
            &mut s,
            &piece(0, offset as u32, &payload[offset..offset + BLOCK]),
        )
        .await;
    }
    expect_quiet(&s).await;
    send(&mut slow, &piece(0, 0, &payload[..BLOCK])).await;
    let mut s = slow;
    assert_eq!(read(&mut s).await, [4, 0, 0, 0, 0]);
    assert_eq!(read(&mut s).await, [3]);
    finished(&site).await;
    wait(&mut task, BtState::Seeding).await;
    assert_eq!(fs::read(out).unwrap(), payload);
    assert_eq!(
        app.management().session().await.unwrap().windows,
        Default::default()
    );
    command(&app, Command::Remove(task.id())).await;
    app.shutdown().await.unwrap();
}

/// 持续传输的 Peer 依次请求各块，整片校验后才能通告 HAVE。
#[tokio::test]
async fn serial_peer_outlives_initial_deadline_and_requests_one_block_at_a_time() {
    let dir = tempfile::tempdir().unwrap();
    let (site, remote) = (server().await, server().await);
    let payload = [vec![1u8; 16384], vec![2; 16384], vec![3; 37]].concat();
    let data = single(&payload, 32768);
    let torrent = Torrent::parse(&encoding::dict(&[
        (b"announce", encoding::bytes(endpoint(&site).as_bytes())),
        (b"info", data[7..data.len() - 1].to_vec()),
    ]))
    .unwrap();
    let hash = torrent.info_hash();
    let source = BtSource::Torrent {
        torrent,
        entries: files(&dir, payload.len() as u64),
    };
    let mut cfg = settings();
    cfg.session_timeout = Duration::from_secs(2);
    cfg.connection.idle_timeout = Duration::from_secs(20);
    let app = open(&dir).await;
    let mut task = app.add_bt(source, Arc::new(cfg), false).await.unwrap();
    announce(&site, &remote).await;
    let mut s = socket(&remote, hash).await;
    start(&mut s, 0xc0, 0).await;
    assert_eq!(read(&mut s).await, request(6, 0, 0, 16384));
    advance_peer_clock(3).await;
    assert!(
        timeout(Duration::from_millis(40), s.read_u8())
            .await
            .is_err()
    );
    send(&mut s, &piece(0, 0, &payload[..16384])).await;
    assert_eq!(read(&mut s).await, request(6, 0, 16384, 16384));
    send(&mut s, &piece(0, 16384, &payload[16384..32768])).await;
    assert_eq!(read(&mut s).await, [4, 0, 0, 0, 0]);
    assert_eq!(read(&mut s).await, request(6, 1, 0, 37));
    send(&mut s, &piece(1, 0, &payload[32768..])).await;
    finished(&site).await;
    wait(&mut task, BtState::Seeding).await;
    assert_eq!(fs::read(dir.path().join("out")).unwrap(), payload);
    // 做种时暂停只收回上传资格，恢复后可以继续在原连接提供已验证数据。
    assert_eq!(read(&mut s).await, [4, 0, 0, 0, 1]);
    assert_eq!(read(&mut s).await, [3]);
    send(&mut s, &[2]).await;
    assert_eq!(read(&mut s).await, [1]);
    command(&app, Command::Pause(Target::Task(task.id()))).await;
    wait(&mut task, BtState::Paused).await;
    assert_eq!(read(&mut s).await, [0]);
    let paused = app.management().session().await.unwrap();
    assert_eq!(paused.network.connected, 1);
    assert_eq!(paused.windows, Default::default());
    assert_eq!(paused.active.uploads, 0);
    command(&app, Command::Resume(Target::Task(task.id()))).await;
    wait(&mut task, BtState::Seeding).await;
    assert_eq!(read(&mut s).await, [1]);
    send(&mut s, &request(6, 1, 0, 37)).await;
    assert_eq!(read(&mut s).await, piece(1, 0, &payload[32768..]));
    command(&app, Command::Remove(task.id())).await;
    assert_eq!(
        app.management().session().await.unwrap().network.connected,
        0
    );
    app.shutdown().await.unwrap();
}

/// 反复收到控制帧也不能延长请求截止时间。暂停、继续不能让故障节点跳过冷却。
#[tokio::test]
async fn stalled_peer_cools_down_across_pause_and_releases_the_piece() {
    let dir = tempfile::tempdir().unwrap();
    let (site, remote) = (server().await, server().await);
    let mut cfg = settings();
    cfg.connection.idle_timeout = Duration::from_secs(10);
    let app = open(&dir).await;
    let mut task = app
        .add_bt(source(&dir, &site, false), Arc::new(cfg), false)
        .await
        .unwrap();
    let hash = tracker::torrent(&[endpoint(&site)], false).info_hash();
    announce(&site, &remote).await;
    let mut s = socket(&remote, hash).await;
    start(&mut s, 0x80, 0).await;
    assert_eq!(read(&mut s).await, request(6, 0, 0, 4));
    advance_peer_clock(6).await;
    send(&mut s, &[]).await;
    advance_peer_clock(5).await;
    assert_eq!(read(&mut s).await, request(8, 0, 0, 4));
    timeout(TIME, async {
        while !matches!(
            task.last_error(),
            Some(download_kernel::bt::discovery::Failure::Peer(
                BtError::Timeout
            ))
        ) {
            tokio::task::yield_now().await;
        }
    })
    .await
    .unwrap();
    command(&app, Command::Pause(Target::Task(task.id()))).await;
    wait(&mut task, BtState::Paused).await;
    command(&app, Command::Resume(Target::Task(task.id()))).await;
    wait(&mut task, BtState::Downloading).await;
    advance_peer_clock(8).await;
    quiet(&remote).await;
    advance_peer_clock(3).await;
    let mut peer = socket(&remote, hash).await;
    download(&mut peer).await;
    finished(&site).await;
    wait(&mut task, BtState::Seeding).await;
    app.set_online(false).await.unwrap();
    let view = app.management().session().await.unwrap();
    assert_eq!(view.network.occupied, 0);
    assert_eq!(view.network.discoveries, 0);
    quiet(&site).await;
    app.shutdown().await.unwrap();
}

#[tokio::test]
async fn scoped_timeout_returns_block_and_reuses_socket_after_backoff() {
    let dir = tempfile::tempdir().unwrap();
    let app = Runtime::open_task_scoped(runtime_config(common::limits()), dir.path())
        .await
        .unwrap();
    let (site, remote) = (server().await, server().await);
    let task = app
        .add_bt(source(&dir, &site, false), Arc::new(settings()), false)
        .await
        .unwrap();
    announce(&site, &remote).await;
    let hash = tracker::torrent(&[endpoint(&site)], false).info_hash();
    let mut s = socket(&remote, hash).await;
    assert_eq!(read(&mut s).await, [5, 0]);
    send(&mut s, &[5, 128]).await;
    assert_eq!(read(&mut s).await, [2]);
    advance_peer_clock(35).await;
    send(&mut s, &[1]).await;
    assert_eq!(read(&mut s).await, request(6, 0, 0, 4));
    advance_peer_clock(11).await;
    assert_eq!(read(&mut s).await, request(8, 0, 0, 4));
    assert_eq!(
        app.management().session().await.unwrap().windows.requests,
        0
    );
    send(&mut s, &piece(0, 0, b"late")).await;
    assert!(
        timeout(Duration::from_millis(50), s.read_u8())
            .await
            .is_err()
    );
    advance_peer_clock(11).await;
    assert_eq!(read(&mut s).await, request(6, 0, 0, 4));
    // 第二次超时后继续复用原连接，10 秒时还不能再次领取，20 秒才恢复。
    advance_peer_clock(11).await;
    assert_eq!(read(&mut s).await, request(8, 0, 0, 4));
    advance_peer_clock(11).await;
    assert!(
        timeout(Duration::from_millis(50), s.read_u8())
            .await
            .is_err()
    );
    advance_peer_clock(10).await;
    assert_eq!(read(&mut s).await, request(6, 0, 0, 4));
    send(&mut s, &piece(0, 0, b"data")).await;
    assert_eq!(read(&mut s).await, [4, 0, 0, 0, 0]);
    command(&app, Command::Remove(task.id())).await;
    app.shutdown().await.unwrap();
}

#[tokio::test]
async fn scoped_tracker_ids_are_advisory_and_actual_identity_is_unique() {
    let dir = tempfile::tempdir().unwrap();
    let app = Runtime::open_task_scoped(runtime_config(common::limits()), dir.path())
        .await
        .unwrap();
    let (site, a, b) = (server().await, server().await, server().await);
    let mut cfg = settings();
    cfg.connection.expected_peer = None;
    let task = app
        .add_bt(source(&dir, &site, false), Arc::new(cfg), false)
        .await
        .unwrap();
    let hash = tracker::torrent(&[endpoint(&site)], false).info_hash();
    let mut list = vec![b'l'];
    for (listener, id) in [(&a, 7u8), (&a, 7), (&b, 8)] {
        list.extend(encoding::dict(&[
            (b"ip", encoding::bytes(b"127.0.0.1")),
            (b"peer id", encoding::bytes(&[id; 20])),
            (
                b"port",
                encoding::int(listener.local_addr().unwrap().port() as usize),
            ),
        ]));
    }
    list.push(b'e');
    reply(
        &site,
        &encoding::dict(&[(b"interval", encoding::int(3600)), (b"peers", list)]),
    )
    .await;
    let mut first = socket(&a, hash).await;
    start(&mut first, 0x80, 0).await;
    assert_eq!(read(&mut first).await, request(6, 0, 0, 4));
    let mut dup = socket(&b, hash).await;
    assert_eq!(
        timeout(TIME, dup.read(&mut [0; 1])).await.unwrap().unwrap(),
        0
    );
    quiet(&a).await;
    send(&mut first, &piece(0, 0, b"data")).await;
    assert_eq!(read(&mut first).await, [4, 0, 0, 0, 0]);
    command(&app, Command::Remove(task.id())).await;
    app.shutdown().await.unwrap();
}

#[tokio::test]
async fn scoped_pex_discovery_and_task_delta_share_the_existing_connection() {
    let dir = tempfile::tempdir().unwrap();
    let app = Runtime::open_task_scoped(runtime_config(common::limits()), dir.path())
        .await
        .unwrap();
    let (site, intro, remote) = (server().await, server().await, server().await);
    let cfg = Arc::new(BtConfig {
        connection: Config {
            expected_peer: None,
            idle_timeout: Duration::from_secs(180),
            ..config()
        },
        pex: Some(download_kernel::bt::pex::Settings {
            forward: Arc::new(|_, _| true),
            ..pex::settings()
        }),
        utp: Some(Arc::new(BtUtp::after_tcp(
            ([127, 0, 0, 1], 0).into(),
            Arc::new(|a| a.ip().is_loopback()),
        ))),
        ..settings()
    });
    let task = app
        .add_bt(source(&dir, &site, false), cfg, false)
        .await
        .unwrap();
    announce(&site, &intro).await;
    let hash = tracker::torrent(&[endpoint(&site)], false).info_hash();
    let (mut a, _) = timeout(TIME, intro.accept()).await.unwrap().unwrap();
    let mut hello = [0; 68];
    a.read_exact(&mut hello).await.unwrap();
    a.write_all(&extended(hash, [3; 20])).await.unwrap();
    let hello = read(&mut a).await;
    assert!(hello.windows(6).any(|v| v == b"ut_pex"));
    assert!(!hello.windows(12).any(|v| v == b"ut_holepunch"));
    assert_eq!(read(&mut a).await, [5, 0]);
    let addr = remote.local_addr().unwrap();
    pex::report(&mut a, addr).await;
    let mut b = socket(&remote, hash).await;
    assert_eq!(read(&mut b).await, [5, 0]);
    let update = read(&mut a).await;
    assert_eq!(&update[..2], &[20, 9]);
    assert!(update.windows(8).any(|v| v == b"5:added6"));
    assert!(update.windows(6).any(|v| v == compact(addr)));
    assert!(
        !update
            .windows(6)
            .any(|v| v == compact(intro.local_addr().unwrap()))
    );
    drop(b);
    timeout(TIME, async {
        while app.management().session().await.unwrap().network.connected != 1 {
            tokio::task::yield_now().await;
        }
    })
    .await
    .unwrap();
    advance_peer_clock(55).await;
    assert!(
        timeout(Duration::from_millis(50), a.read_u8())
            .await
            .is_err()
    );
    advance_peer_clock(6).await;
    let update = read(&mut a).await;
    assert_eq!(&update[..2], &[20, 9]);
    assert!(update.windows(10).any(|v| v == b"7:dropped6"));
    assert!(update.windows(6).any(|v| v == compact(addr)));
    command(&app, Command::Remove(task.id())).await;
    app.shutdown().await.unwrap();
}

#[tokio::test]
async fn scoped_pex_disconnect_keeps_inflight_handshake() {
    let dir = tempfile::tempdir().unwrap();
    let app = Runtime::open_task_scoped(runtime_config(common::limits()), dir.path())
        .await
        .unwrap();
    let (site, intro, remote) = (server().await, server().await, server().await);
    let cfg = Arc::new(BtConfig {
        connection: Config {
            expected_peer: None,
            ..config()
        },
        pex: Some(pex::settings()),
        ..settings()
    });
    let task = app
        .add_bt(source(&dir, &site, false), cfg, false)
        .await
        .unwrap();
    announce(&site, &intro).await;
    let hash = tracker::torrent(&[endpoint(&site)], false).info_hash();
    let (mut a, _) = timeout(TIME, intro.accept()).await.unwrap().unwrap();
    let mut hello = [0; 68];
    a.read_exact(&mut hello).await.unwrap();
    a.write_all(&extended(hash, [3; 20])).await.unwrap();
    read(&mut a).await;
    assert_eq!(read(&mut a).await, [5, 0]);
    pex::report(&mut a, remote.local_addr().unwrap()).await;
    let (mut b, _) = timeout(TIME, remote.accept()).await.unwrap().unwrap();
    b.read_exact(&mut hello).await.unwrap();
    drop(a);
    timeout(TIME, async {
        while app.management().session().await.unwrap().network.connected > 1 {
            tokio::task::yield_now().await;
        }
    })
    .await
    .unwrap();
    b.write_all(&handshake(hash, THEIR)).await.unwrap();
    assert_eq!(read(&mut b).await, [5, 0]);
    command(&app, Command::Remove(task.id())).await;
    app.shutdown().await.unwrap();
}
