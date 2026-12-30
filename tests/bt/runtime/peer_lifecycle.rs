//! 托管连接的暂停复用、空闲超时与名额归还。回环对端直接核对协议帧。
use super::*;

async fn wait_body_bytes(app: &Runtime, id: download_kernel::TaskId, bytes: u128) {
    timeout(TIME, async {
        while app.task_transferred(id, Down) != bytes {
            tokio::task::yield_now().await;
        }
    })
    .await
    .unwrap();
}

/// 只有一个流名额时，没有空间提前附加反向上传。最后一片提交须在原连接
/// 通知 HAVE 并响应上传，且禁用分享后不能重新取得下载权限。
#[tokio::test]
async fn seeding_reuses_the_last_stream_only_while_sharing_is_allowed() {
    let dir = tempfile::tempdir().unwrap();
    let mut limits = common::limits();
    limits.task_streams = 1;
    limits.streams_per_connection = 1;
    let app = open_with_limits(&dir, limits).await;
    let (site, peer) = (server().await, server().await);
    let mut task = app
        .add_bt(source(&dir, &site, false), Arc::new(settings()), false)
        .await
        .unwrap();
    announce(&site, &peer).await;
    let hash = tracker::torrent(&[endpoint(&site)], false).info_hash();
    let mut s = socket(&peer, hash).await;
    start(&mut s, 0x80, 0).await;
    assert_eq!(read(&mut s).await, request(6, 0, 0, 4));
    let id = task.id();
    let before = app.management().connections(id).await.unwrap();
    assert_eq!((before[0].downloads, before[0].uploads), (1, 0));
    send(&mut s, &piece(0, 0, b"data")).await;
    let mut updates = [read(&mut s).await, read(&mut s).await];
    updates.sort();
    assert_eq!(updates, [vec![3], vec![4, 0, 0, 0, 0]]);
    finished(&site).await;
    wait(&mut task, BtState::Seeding).await;
    let after = app.management().connections(id).await.unwrap();
    assert_eq!(after.len(), 1);
    assert_eq!(after[0].id, before[0].id);
    assert_eq!((after[0].downloads, after[0].uploads), (0, 1));
    send(&mut s, &[2]).await;
    assert_eq!(read(&mut s).await, [1]);
    send(&mut s, &request(6, 0, 0, 4)).await;
    assert_eq!(read(&mut s).await, piece(0, 0, b"data"));
    tokio::join!(command(&app, Command::Sharing(id, false)), stopped(&site));
    assert_peer_released(&app, &mut s).await;
    app.shutdown().await.unwrap();
}

#[tokio::test]
async fn queued_bitfield_survives_completion_by_another_peer() {
    queued_bitfield(false).await;
}

#[tokio::test]
async fn stopping_sharing_revokes_a_queued_bitfield_after_completion() {
    queued_bitfield(true).await;
}

/// 第二条连接在等待首份位图的控制预算时，第一条连接提交最后一片。
/// 原下载名额已转给上传，只有分享仍获准时才能继续通告新片。
async fn queued_bitfield(stop_sharing: bool) {
    let dir = tempfile::tempdir().unwrap();
    let mut limits = common::limits();
    limits.task_streams = 2;
    limits.streams_per_connection = 1;
    let mut config = runtime_config(limits);
    config.control_upload.burst_messages = 1.try_into().unwrap();
    config.control_upload.messages_per_second = 50.try_into().unwrap();
    let app = Runtime::open_trial(config, dir.path()).await.unwrap();
    let (site, first, second) = (server().await, server().await, server().await);
    let mut cfg = settings();
    cfg.connection.expected_peer = None;
    let task = app
        .add_bt(source(&dir, &site, false), Arc::new(cfg), false)
        .await
        .unwrap();
    let mut peers = compact(first.local_addr().unwrap());
    peers.extend(compact(second.local_addr().unwrap()));
    reply(&site, &response(&peers)).await;
    let hash = tracker::torrent(&[endpoint(&site)], false).info_hash();
    let mut seed = socket(&first, hash).await;
    start(&mut seed, 0x80, 0).await;
    assert_eq!(read(&mut seed).await, request(6, 0, 0, 4));
    let (mut other, _) = timeout(TIME, second.accept()).await.unwrap().unwrap();
    let mut hello = [0; 68];
    timeout(TIME, other.read_exact(&mut hello))
        .await
        .unwrap()
        .unwrap();
    assert_eq!(hello.as_slice(), advertised(hash, OUR));

    // 固定时钟，让扩展握手用掉唯一令牌。回环 I/O 和落盘仍按真实时间设置上限。
    tokio::time::pause();
    tokio::time::advance(Duration::from_secs(1)).await;
    let deadline = std::time::Instant::now() + TIME;
    let watchdog = async {
        while std::time::Instant::now() < deadline {
            // 保持就绪，避免 Tokio 在等待真实套接字时自动推进虚拟时钟。
            tokio::task::yield_now().await;
        }
    };
    tokio::select! {
        _ = async {
            other.write_all(&extended(hash, [3; 20])).await.unwrap();
            assert_eq!(&read(&mut other).await[..2], &[20, 0]);
            while app.management().session().await.unwrap().control_upload.waiting == 0 {
                tokio::task::yield_now().await;
            }
            send(&mut seed, &piece(0, 0, b"data")).await;
            while app.management().snapshot(task.id()).await.unwrap().task.download != Download::Completed {
                tokio::task::yield_now().await;
            }
            if stop_sharing {
                command(&app, Command::Sharing(task.id(), false)).await;
                assert_eq!(other.read(&mut [0; 1]).await.unwrap(), 0);
                assert!(app.management().connections(task.id()).await.unwrap().is_empty());
            }
        } => {}
        _ = watchdog => panic!("排队位图期间的任务完成或分享撤销超时"),
    }
    tokio::time::resume();
    if stop_sharing {
        app.set_online(false).await.unwrap();
        app.shutdown().await.unwrap();
        return;
    }
    assert_eq!(read(&mut other).await, [5, 0]);
    assert_eq!(read(&mut other).await, [4, 0, 0, 0, 0]);
    send(&mut other, &[2]).await;
    assert_eq!(read(&mut other).await, [1]);
    send(&mut other, &request(6, 0, 0, 4)).await;
    assert_eq!(read(&mut other).await, piece(0, 0, b"data"));
    finished(&site).await;
    let (result, ()) = tokio::join!(app.shutdown(), stopped(&site));
    result.unwrap();
}

/// 叠加任务和协议暂停后，必须等最后一道闸门打开才能继续请求。
/// 暂停前发出的请求可能在取消后收到正文，不能沿用已经归还的写入窗口。
#[tokio::test]
async fn paused_peer_releases_windows_and_resumes_on_the_same_connection() {
    let dir = tempfile::tempdir().unwrap();
    let app = open(&dir).await;
    let (site, extra, remote) = (server().await, server().await, server().await);
    let payload = [vec![1; 16384], vec![2; 16384]].concat();
    let torrent =
        tracker::metainfo_with_trackers(&[endpoint(&site)], false, single(&payload, payload.len()));
    let hash = torrent.info_hash();
    let source = BtSource::Torrent {
        torrent,
        entries: files(&dir, payload.len() as u64),
    };
    let mut task = app
        .add_bt(source, Arc::new(settings()), false)
        .await
        .unwrap();
    let id = task.id();
    announce(&site, &remote).await;
    let mut s = socket(&remote, hash).await;
    start(&mut s, 0x80, 0).await;
    assert_eq!(read(&mut s).await, request(6, 0, 0, 16384));
    send(&mut s, &piece(0, 0, &payload[..16384])).await;
    assert_eq!(read(&mut s).await, request(6, 0, 16384, 16384));
    timeout(TIME, async {
        loop {
            let windows = app.management().session().await.unwrap().windows;
            if (windows.requests, windows.bytes) == (1, 16384) {
                break;
            }
            tokio::task::yield_now().await;
        }
    })
    .await
    .unwrap();
    let partial = app.management().snapshot(id).await.unwrap().task;
    assert_eq!(partial.written, 16384);
    assert_eq!(
        (partial.verified, partial.recoverable, partial.shareable),
        (0, 0, 0)
    );
    assert_eq!(fs::read(dir.path().join("out")).unwrap(), &payload[..16384]);
    let original = app.management().connections(id).await.unwrap()[0].id;
    advance_peer_clock(4).await;
    command(&app, Command::Pause(Target::Task(id))).await;
    wait(&mut task, BtState::Paused).await;
    assert_eq!(read(&mut s).await, request(8, 0, 16384, 16384));
    assert_eq!(read(&mut s).await, [3]);
    send(&mut s, &piece(0, 16384, &[0; 16384])).await;
    command(&app, Command::Pause(Target::Protocol(Protocol::Bt))).await;
    command(&app, Command::Resume(Target::Task(id))).await;
    app.update_bt_trackers(id, vec![endpoint(&extra)], None)
        .await
        .unwrap();
    quiet(&extra).await;
    quiet(&remote).await;
    assert!(
        timeout(Duration::from_millis(45), s.read_u8())
            .await
            .is_err()
    );
    let paused = app.management().session().await.unwrap();
    assert_eq!(paused.network.connected, 1);
    assert_eq!(paused.network.dialing, 0);
    assert_eq!(paused.network.discoveries, 0);
    assert_eq!(paused.windows, Default::default());
    assert_eq!(paused.active.downloads, 0);
    // 跨过暂停前的旧截止时间，暂停后的新期限尚未到达。
    advance_peer_clock(7).await;

    command(&app, Command::Resume(Target::Protocol(Protocol::Bt))).await;
    wait(&mut task, BtState::Downloading).await;
    assert!(
        reply(&extra, &response(&[]))
            .await
            .contains("event=started")
    );
    assert_eq!(read(&mut s).await, [2]);
    assert_eq!(
        app.management().connections(id).await.unwrap()[0].id,
        original
    );
    // 暂停清理未校验的内存块，恢复后重新领取。
    assert_eq!(read(&mut s).await, request(6, 0, 0, 16384));
    send(&mut s, &piece(0, 0, &payload[..16384])).await;
    assert_eq!(read(&mut s).await, request(6, 0, 16384, 16384));
    send(&mut s, &piece(0, 16384, &payload[16384..])).await;
    tokio::join!(finished(&site), finished(&extra));
    wait(&mut task, BtState::Seeding).await;
    assert_eq!(fs::read(dir.path().join("out")).unwrap(), payload);
    command(&app, Command::Remove(id)).await;
    app.shutdown().await.unwrap();
}

/// 这些场景只有一条 Peer 连接。在 TCP 关闭后核对逻辑通道、正文名额以及磁盘窗口。
async fn assert_peer_released(app: &Runtime, s: &mut TcpStream) {
    assert_eq!(
        timeout(Duration::from_secs(2), s.read(&mut [0; 1]))
            .await
            .unwrap()
            .unwrap(),
        0
    );
    timeout(TIME, async {
        loop {
            let view = app.management().session().await.unwrap();
            if view.network.occupied == 0
                && view.network.streams == 0
                && view.windows == Default::default()
            {
                assert_eq!(view.network.draining, 0);
                assert_eq!((view.active.downloads, view.active.uploads), (0, 0));
                return;
            }
            tokio::task::yield_now().await;
        }
    })
    .await
    .expect("Peer 退出后仍有资源未回收");
}

/// 首轮写入尾块，后续每轮只撤销、重领首块。两阶段各推进 30 秒，1440 轮覆盖一天。
/// 反复在同一条连接上归还窗口、复用上传方向，最后断网收回整个连接。
#[tokio::test]
async fn one_peer_recycles_windows_and_uploads_across_repeated_pauses() {
    let rounds = churn::rounds();
    let dir = tempfile::tempdir().unwrap();
    let app = open(&dir).await;
    let (site, remote) = (server().await, server().await);
    let payload = [vec![1; 16384], vec![2; 16384]].concat();
    let torrent =
        tracker::metainfo_with_trackers(&[endpoint(&site)], false, single(&payload, payload.len()));
    let hash = torrent.info_hash();
    let source = BtSource::Torrent {
        torrent,
        entries: files(&dir, payload.len() as u64),
    };
    let mut cfg = settings();
    cfg.connection.idle_timeout = Duration::from_secs(120);
    let mut task = app.add_bt(source, Arc::new(cfg), false).await.unwrap();
    let id = task.id();
    // 站点在模拟期内只处理 started 和 completed，避免把重复通告误算成 Peer 资源。
    let response = |peers: &[u8]| {
        encoding::dict(&[
            (b"interval", encoding::int(604800)),
            (b"peers", encoding::bytes(peers)),
        ])
    };
    let head = reply(&site, &response(&compact(remote.local_addr().unwrap()))).await;
    assert!(head.contains("event=started"));
    let mut s = socket(&remote, hash).await;
    s.set_nodelay(true).unwrap();
    start(&mut s, 0x80, 0).await;
    let original = app.management().connections(id).await.unwrap()[0].id;
    for round in 1..=rounds {
        assert_eq!(read(&mut s).await, request(6, 0, 0, 16384));
        send(&mut s, &piece(0, 0, &payload[..16384])).await;
        assert_eq!(read(&mut s).await, request(6, 0, 16384, 16384));
        timeout(TIME, async {
            while app.management().session().await.unwrap().windows.bytes != 16384 {
                tokio::task::yield_now().await;
            }
        })
        .await
        .unwrap();
        if round > 1 {
            send(&mut s, &[]).await;
        }
        command(&app, Command::Pause(Target::Task(id))).await;
        wait(&mut task, BtState::Paused).await;
        assert_eq!(read(&mut s).await, request(8, 0, 16384, 16384));
        assert_eq!(read(&mut s).await, [3]);
        let view = app.management().session().await.unwrap();
        assert_eq!(view.windows, Default::default());
        assert_eq!(view.active.downloads, 0);
        assert_eq!(view.network.occupied, 1);
        advance_peer_clock(30).await;
        command(&app, Command::Resume(Target::Task(id))).await;
        wait(&mut task, BtState::Downloading).await;
        assert_eq!(read(&mut s).await, [2]);
    }
    assert_eq!(read(&mut s).await, request(6, 0, 0, 16384));
    send(&mut s, &piece(0, 0, &payload[..16384])).await;
    assert_eq!(read(&mut s).await, request(6, 0, 16384, 16384));
    send(&mut s, &piece(0, 16384, &payload[16384..])).await;
    wait_body_bytes(
        &app,
        task.id(),
        payload.len() as u128 + rounds as u128 * 16384,
    )
    .await;
    assert!(
        reply(&site, &response(&[]))
            .await
            .contains("event=completed")
    );
    wait(&mut task, BtState::Seeding).await;
    assert_eq!(fs::read(dir.path().join("out")).unwrap(), payload);
    assert_eq!(read(&mut s).await, [4, 0, 0, 0, 0]);
    assert_eq!(read(&mut s).await, [3]);
    send(&mut s, &[2]).await;
    assert_eq!(read(&mut s).await, [1]);
    for round in 1..=rounds {
        advance_peer_clock(30).await;
        send(&mut s, &request(6, 0, 0, 16384)).await;
        assert_eq!(read(&mut s).await, piece(0, 0, &payload[..16384]));
        command(&app, Command::Pause(Target::Task(id))).await;
        wait(&mut task, BtState::Paused).await;
        assert_eq!(read(&mut s).await, [0]);
        let view = app.management().session().await.unwrap();
        assert_eq!(app.task_transferred(id, Upload), round as u128 * 16384);
        assert_eq!(view.windows, Default::default());
        assert_eq!(view.active.uploads, 0);
        assert_eq!(view.network.occupied, 1);
        command(&app, Command::Resume(Target::Task(id))).await;
        wait(&mut task, BtState::Seeding).await;
        assert_eq!(read(&mut s).await, [1]);
    }
    assert_eq!(
        app.management().connections(id).await.unwrap()[0].id,
        original
    );
    app.set_online(false).await.unwrap();
    assert_peer_released(&app, &mut s).await;
    app.shutdown().await.unwrap();
}

/// 只有一个候选名额。每次换网，旧请求、超时退避和来源授权都不能阻碍新网络上的同一地址。
#[tokio::test]
async fn network_rotations_reclaim_outstanding_requests_and_expired_peers() {
    let dir = tempfile::tempdir().unwrap();
    let app = open_with_sources(&dir, 1).await;
    let (site, remote) = (server().await, server().await);
    let mut task = app
        .add_bt(source(&dir, &site, false), Arc::new(settings()), false)
        .await
        .unwrap();
    let hash = tracker::torrent(&[endpoint(&site)], false).info_hash();
    for round in 0..churn::rounds() {
        announce(&site, &remote).await;
        let mut s = socket(&remote, hash).await;
        s.set_nodelay(true).unwrap();
        start(&mut s, 0x80, 0).await;
        assert_eq!(read(&mut s).await, request(6, 0, 0, 4));
        let view = app.management().session().await.unwrap();
        assert_eq!(view.windows.requests, 1);
        if round.is_multiple_of(2) {
            advance_peer_clock(11).await;
            assert_eq!(read(&mut s).await, request(8, 0, 0, 4));
            assert_peer_released(&app, &mut s).await;
        }
        app.set_online(false).await.unwrap();
        wait(&mut task, BtState::Offline).await;
        if !round.is_multiple_of(2) {
            assert_peer_released(&app, &mut s).await;
        }
        let net = app.management().session().await.unwrap().network;
        assert!(net.epoch > view.network.epoch);
        assert_eq!((net.sources, net.occupied, net.discoveries), (0, 0, 0));
        app.set_online(true).await.unwrap();
    }
    announce(&site, &remote).await;
    let mut s = socket(&remote, hash).await;
    download(&mut s).await;
    finished(&site).await;
    wait(&mut task, BtState::Seeding).await;
    assert_eq!(fs::read(dir.path().join("out")).unwrap(), b"data");
    app.set_online(false).await.unwrap();
    app.shutdown().await.unwrap();
}

/// 暂停时仍需轮询已建立连接，及时发现 EOF、超时和强制关闭。
#[tokio::test]
async fn paused_peer_reaps_remote_eof_timeout_deletion_and_offline() {
    #[derive(Debug)]
    enum End {
        Remote,
        Idle,
        Remove,
        Offline,
    }
    for end in [End::Remote, End::Idle, End::Remove, End::Offline] {
        let dir = tempfile::tempdir().unwrap();
        let app = open(&dir).await;
        let (site, remote) = (server().await, server().await);
        let mut task = app
            .add_bt(source(&dir, &site, false), Arc::new(settings()), false)
            .await
            .unwrap();
        announce(&site, &remote).await;
        let hash = tracker::torrent(&[endpoint(&site)], false).info_hash();
        let mut s = socket(&remote, hash).await;
        assert_eq!(read(&mut s).await, [5, 0]);
        send(&mut s, &[5, 0x80]).await;
        assert_eq!(read(&mut s).await, [2]);
        command(&app, Command::Pause(Target::All)).await;
        wait(&mut task, BtState::Paused).await;
        // 等待对端实际收到 Not Interested，避免把控制器回执当成连接完成状态同步。
        assert_eq!(read(&mut s).await, [3]);
        assert_eq!(
            app.management().session().await.unwrap().network.connected,
            1
        );
        match end {
            End::Remote => s.shutdown().await.unwrap(),
            End::Idle => {
                // Tracker 同时过期，暂停状态禁止重询和重新拨号。
                advance_peer_clock(61).await;
            }
            End::Remove => command(&app, Command::Remove(task.id())).await,
            End::Offline => app.set_online(false).await.unwrap(),
        }
        assert_peer_released(&app, &mut s).await;
        quiet(&remote).await;
        quiet(&site).await;
        app.shutdown().await.unwrap();
    }
}

#[tokio::test]
async fn explicit_choke_releases_requests_but_survives_idle_until_unchoke() {
    let dir = tempfile::tempdir().unwrap();
    let app = open(&dir).await;
    let (site, remote) = (server().await, server().await);
    let task = app
        .add_bt(source(&dir, &site, false), Arc::new(settings()), false)
        .await
        .unwrap();
    announce(&site, &remote).await;
    let hash = tracker::torrent(&[endpoint(&site)], false).info_hash();
    let mut s = socket(&remote, hash).await;
    start(&mut s, 0x80, 0).await;
    let mut req = read(&mut s).await;
    assert_eq!(req[0], 6);
    send(&mut s, &[0]).await;
    req[0] = 8;
    assert_eq!(read(&mut s).await, req);
    advance_peer_clock(15).await;
    send(&mut s, &[1]).await;
    req[0] = 6;
    assert_eq!(read(&mut s).await, req);
    command(&app, Command::Remove(task.id())).await;
    app.shutdown().await.unwrap();
}

/// 只发送控制消息不能长期占用活动连接，未进入下载阶段也要检查。
#[tokio::test]
async fn control_only_peer_releases_its_slot_despite_periodic_keepalives() {
    let dir = tempfile::tempdir().unwrap();
    let app = open(&dir).await;
    let (site, remote) = (server().await, server().await);
    let mut task = app
        .add_bt(source(&dir, &site, false), Arc::new(settings()), false)
        .await
        .unwrap();
    announce(&site, &remote).await;
    let hash = tracker::torrent(&[endpoint(&site)], false).info_hash();
    let mut s = socket(&remote, hash).await;
    assert_eq!(read(&mut s).await, [5, 0]);
    wait(&mut task, BtState::Downloading).await;
    // 空闲上限是 10 秒。确保每个 KeepAlive 已被实际读取，单次静默均短于上限。
    for _ in 0..2 {
        advance_peer_clock(4).await;
        let prior = app
            .management()
            .session()
            .await
            .unwrap()
            .control_download
            .bytes
            .transferred;
        send(&mut s, &[]).await;
        timeout(TIME, async {
            while app
                .management()
                .session()
                .await
                .unwrap()
                .control_download
                .bytes
                .transferred
                < prior + 4
            {
                tokio::task::yield_now().await;
            }
        })
        .await
        .unwrap();
    }
    advance_peer_clock(4).await;
    assert_peer_released(&app, &mut s).await;
    command(&app, Command::Remove(task.id())).await;
    app.shutdown().await.unwrap();
}

/// 对端只送来半帧时，暂停回执不能等待剩余正文，也不能继续占用下载窗口。
#[tokio::test]
async fn paused_peer_releases_partial_frame_before_discard_times_out() {
    let dir = tempfile::tempdir().unwrap();
    let app = open(&dir).await;
    let (site, remote) = (server().await, server().await);
    let mut task = app
        .add_bt(source(&dir, &site, false), Arc::new(settings()), false)
        .await
        .unwrap();
    announce(&site, &remote).await;
    let hash = tracker::torrent(&[endpoint(&site)], false).info_hash();
    let mut s = socket(&remote, hash).await;
    start(&mut s, 0x80, 0).await;
    assert_eq!(read(&mut s).await, request(6, 0, 0, 4));
    let body = piece(0, 0, b"data");
    s.write_u32(body.len() as u32).await.unwrap();
    s.write_all(&body[..body.len() - 2]).await.unwrap();
    wait_body_bytes(&app, task.id(), 2).await;
    command(&app, Command::Pause(Target::Task(task.id()))).await;
    wait(&mut task, BtState::Paused).await;
    assert_eq!(read(&mut s).await, request(8, 0, 0, 4));
    assert_eq!(read(&mut s).await, [3]);
    let view = app.management().session().await.unwrap();
    assert_eq!(view.network.connected, 1);
    assert_eq!(view.windows, Default::default());
    assert_eq!(view.active.downloads, 0);
    // 等待帧边界的限时短于普通空闲上限，不可复用的流必须关闭。
    advance_peer_clock(3).await;
    assert_peer_released(&app, &mut s).await;
    app.shutdown().await.unwrap();
}

/// 全局只有一个位置时，另一个任务的 Tracker 必须能回收暂停连接。
/// 原连接的空闲超时长于本测试的截止时间，避免把自然退出误判为主动让位。
#[tokio::test]
async fn paused_peer_yields_the_only_connection_to_another_task() {
    let dir = tempfile::tempdir().unwrap();
    let mut limits = common::limits();
    limits.connections = 1;
    let windows = WindowConfig {
        requests: 1,
        task_requests: 1,
        bytes: 16384,
        disk_jobs: 1,
        disk_high: 16384,
        disk_low: 8192,
    };
    let app = Runtime::open_trial(app::settings(limits, windows, TIME), dir.path())
        .await
        .unwrap();
    let (site, remote, second) = (server().await, server().await, server().await);
    let mut cfg = settings();
    cfg.connection.idle_timeout = TIME * 3;
    let mut first = app
        .add_bt(source(&dir, &site, false), Arc::new(cfg), false)
        .await
        .unwrap();
    announce(&site, &remote).await;
    let hash = tracker::torrent(&[endpoint(&site)], false).info_hash();
    let mut peer = socket(&remote, hash).await;
    assert_eq!(read(&mut peer).await, [5, 0]);
    command(&app, Command::Pause(Target::Task(first.id()))).await;
    wait(&mut first, BtState::Paused).await;
    assert_eq!(
        app.management().session().await.unwrap().network.occupied,
        1
    );

    let other = BtSource::Torrent {
        torrent: tracker::torrent(&[endpoint(&second)], true),
        entries: vec![Entry::Selected {
            path: dir.path().join("second"),
            length: 4,
            share: true,
        }],
    };
    let second_task = app
        .add_bt(other, Arc::new(settings()), false)
        .await
        .unwrap();
    assert!(
        reply(&second, &response(&[]))
            .await
            .contains("event=started")
    );
    assert_eq!(
        timeout(TIME, peer.read(&mut [0; 1]))
            .await
            .unwrap()
            .unwrap(),
        0
    );
    assert!(
        app.management()
            .connections(first.id())
            .await
            .unwrap()
            .is_empty()
    );
    assert_eq!(first.state(), BtState::Paused);
    command(&app, Command::Remove(second_task.id())).await;
    app.shutdown().await.unwrap();
}

/// 每隔 6 秒发一个字节，单次间隔小于 10 秒上限，累计等待仍须受限。
#[tokio::test]
async fn trickling_body_cannot_hold_the_window_indefinitely() {
    let dir = tempfile::tempdir().unwrap();
    let app = open(&dir).await;
    let (site, remote) = (server().await, server().await);
    let task = app
        .add_bt(source(&dir, &site, false), Arc::new(settings()), false)
        .await
        .unwrap();
    announce(&site, &remote).await;
    let hash = tracker::torrent(&[endpoint(&site)], false).info_hash();
    let mut s = socket(&remote, hash).await;
    start(&mut s, 0x80, 0).await;
    assert_eq!(read(&mut s).await, request(6, 0, 0, 4));
    let body = piece(0, 0, b"data");
    s.write_u32(body.len() as u32).await.unwrap();
    s.write_all(&body[..body.len() - 3]).await.unwrap();
    // 半帧计入网络流量，不允许写入文件。
    for n in 1..=2 {
        if n == 2 {
            advance_peer_clock(6).await;
            s.write_all(b"a").await.unwrap();
        }
        wait_body_bytes(&app, task.id(), n).await;
        let state = app.management().snapshot(task.id()).await.unwrap().task;
        assert_eq!(
            (
                state.written,
                state.verified,
                state.recoverable,
                state.shareable
            ),
            (0, 0, 0, 0)
        );
        assert!(fs::read(dir.path().join("out")).unwrap().is_empty());
    }
    assert_eq!(
        app.management().session().await.unwrap().windows.requests,
        1
    );
    advance_peer_clock(6).await;
    assert_peer_released(&app, &mut s).await;
    assert!(matches!(
        task.last_error(),
        Some(download_kernel::bt::discovery::Failure::Peer(
            BtError::Timeout
        ))
    ));
    quiet(&remote).await;
    app.shutdown().await.unwrap();
}
