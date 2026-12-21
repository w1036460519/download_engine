//! 托管连接的暂停复用、空闲超时与名额归还。回环对端直接核对协议帧。
use super::*;

async fn wait_body_bytes(app: &Runtime, bytes: u128) {
    timeout(TIME, async {
        while app
            .management()
            .session()
            .await
            .unwrap()
            .bt_traffic
            .body
            .received
            != bytes
        {
            tokio::task::yield_now().await;
        }
    })
    .await
    .unwrap();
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
    for offset in [0, 16384] {
        assert_eq!(read(&mut s).await, request(6, 0, offset, 16384));
    }
    // 后半块已到达但不能单独提交。暂停必须同时回收请求窗口和乱序缓冲。
    send(&mut s, &piece(0, 16384, &payload[16384..])).await;
    timeout(TIME, async {
        while app.management().session().await.unwrap().windows.requests != 1 {
            tokio::task::yield_now().await;
        }
    })
    .await
    .unwrap();
    let original = app.management().connections(id).await.unwrap()[0].id;
    advance_peer_clock(4).await;
    assert_eq!(
        app.management().session().await.unwrap().windows.bytes,
        payload.len()
    );
    command(&app, Command::Pause(Target::Task(id))).await;
    wait(&mut task, BtState::Paused).await;
    assert_eq!(read(&mut s).await, request(8, 0, 0, 16384));
    assert_eq!(read(&mut s).await, [3]);
    send(&mut s, &piece(0, 0, &[0; 16384])).await;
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
    for (i, bytes) in payload.as_chunks::<16384>().0.iter().enumerate() {
        let offset = (i * 16384) as u32;
        assert_eq!(read(&mut s).await, request(6, 0, offset, 16384));
        send(&mut s, &piece(0, offset, bytes)).await;
    }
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
            .bt_traffic
            .peer_tcp
            .received;
        send(&mut s, &[]).await;
        timeout(TIME, async {
            while app
                .management()
                .session()
                .await
                .unwrap()
                .bt_traffic
                .peer_tcp
                .received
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
    wait_body_bytes(&app, 2).await;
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
    wait_body_bytes(&app, 1).await;
    advance_peer_clock(6).await;
    s.write_all(b"a").await.unwrap();
    wait_body_bytes(&app, 2).await;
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
