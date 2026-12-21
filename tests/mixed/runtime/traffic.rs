//! 应用层限速和流量核对。
use super::*;

struct Sources {
    web: TcpStream,
    bt: TcpStream,
    ed: TcpStream,
}

async fn queued(m: &Management, scope: Scope, count: usize) {
    let result = timeout(TIME, async {
        while m.limit(scope).await.unwrap().waiting != count {
            tokio::time::sleep(Duration::from_millis(1)).await;
        }
    })
    .await;
    assert!(
        result.is_ok(),
        "等待 {scope:?} 的 {count} 路正文，当前 {:?}",
        m.limit(scope).await.unwrap()
    );
}

async fn send_http(s: &mut TcpStream) {
    s.write_all(format!("HTTP/1.1 200 OK\r\nContent-Length: {BLOCK}\r\n\r\n").as_bytes())
        .await
        .unwrap();
    s.write_all(&LAST_HTTP).await.unwrap();
}

async fn compete(sites: &Sites, m: &Management) -> Sources {
    let (mut web, mut bt, mut ed) =
        tokio::join!(sites.request(), sites.bt_socket(), sites.ed_socket());
    // 所有握手和请求都已就绪。用管理命令将共享桶收紧，等三个真实等待者入队。
    set_limit(m, Scope::Combined, rate(1, 1)).await;
    send_http(&mut web).await;
    bt::send(&mut bt, &bt::piece(0, 0, &LAST_BT)).await;
    ed.write_all(&ed::response(ed::digest(&LAST_ED), 0, &LAST_ED))
        .await
        .unwrap();
    queued(m, Scope::Combined, 3).await;
    Sources { web, bt, ed }
}

#[tokio::test]
async fn freeing_one_of_two_peer_connections_admits_http_without_retry_or_bt_reconnect() {
    use download_kernel::network::NetworkError;

    let sites = Sites::new().await;
    let mut cfg = settings();
    cfg.network.connections = 2;
    cfg.retry.initial_delay = Duration::from_millis(30);
    assert_eq!(cfg.retry.max_retries, 0);
    let app = sites.open(cfg).await;
    let mut tasks = sites.add(&app, true).await;
    let [h, b, e] = tasks.ids();
    let m = app.management();
    command(&app, Command::Resume(Target::Task(b))).await;
    command(&app, Command::Resume(Target::Task(e))).await;
    let (_bt, mut ed) = tokio::join!(sites.bt_socket(), sites.ed_socket());
    let peer = m.connections(b).await.unwrap()[0].id;
    command(&app, Command::Resume(Target::Task(h))).await;
    let waiting = timeout(
        TIME,
        tasks
            .http
            .wait_for(|s| matches!(s, rt::HttpState::Waiting { .. } | rt::HttpState::Failed(_))),
    )
    .await
    .unwrap()
    .unwrap();
    assert!(
        matches!(
            waiting,
            rt::HttpState::Waiting {
                reason: HttpError::Network(NetworkError::Capacity),
                ..
            }
        ),
        "{waiting:?}"
    );
    assert_eq!(m.session().await.unwrap().network.connected, 2);
    assert!(m.connections(h).await.unwrap().is_empty());

    command(&app, Command::Pause(Target::Task(e))).await;
    eof(&mut ed).await;
    let mut web = sites.request().await;
    assert_eq!(m.connections(b).await.unwrap()[0].id, peer);
    assert!(m.connections(e).await.unwrap().is_empty());
    assert_eq!(m.session().await.unwrap().network.connected, 2);
    send_http(&mut web).await;
    tasks
        .states(
            rt::HttpState::Completed,
            rt::BtState::Downloading,
            rt::Ed2kState::Paused,
        )
        .await;
    let (closed, ()) = tokio::join!(app.shutdown(), sites.announce("stopped", &[]));
    closed.unwrap();
}

async fn check_connections(m: &Management, tasks: &Tasks) {
    let session = m.session().await.unwrap();
    assert_eq!(
        (
            session.active.downloads,
            session.network.connected,
            session.windows.requests
        ),
        (3, 3, 3)
    );
    let [h, b, e] = tasks.ids();
    for (id, protocol, other) in [(h, Http, b), (b, Bt, e), (e, Ed2k, h)] {
        let connections = m.connections(id).await.unwrap();
        assert_eq!(connections.len(), 1);
        let c = connections[0];
        assert_eq!(c.downloads, 1);
        assert_eq!(
            c.peer.map(|p| p.protocol),
            (protocol != Http).then_some(protocol)
        );
        let report = m.traffic(id, Down, Some(c.id)).await.unwrap();
        assert_eq!(report.rate_ceiling().unwrap().get(), 1);
        assert!(!report.blocked());
        assert!(
            report
                .layers
                .iter()
                .any(|v| v.scope == Scope::Protocol(protocol, Down) && v.waiting == 1)
        );
        assert_eq!(m.traffic(other, Down, Some(c.id)).await, Err(Error::Stale));
    }
    assert_eq!(m.traffic(h, Upload, None).await, Err(Error::Unsupported));
}

async fn request_ed(task: &rt::Ed2kTask) -> (TcpStream, ed::Job) {
    let listener = tracker::server().await;
    let mut s = TcpStream::connect(addr(&listener)).await.unwrap();
    let stream = next(&listener).await;
    let t = task.clone();
    let job = tokio::spawn(async move { t.accept(stream).await });
    s.write_all(&ed::hello(false)).await.unwrap();
    assert_eq!(ed::read(&mut s).await.1, 0x4c);
    let hash = ed::digest(&LAST_ED);
    s.write_all(&ed::packet(ed::BASE, 0x54, &hash))
        .await
        .unwrap();
    assert_eq!(ed::read(&mut s).await.1, 0x60);
    assert_eq!(ed::read(&mut s).await.1, 0x55);
    s.write_all(&ed::packet(
        ed::BASE,
        0x47,
        &ed::ranges(hash, 0, BLOCK as u32),
    ))
    .await
    .unwrap();
    (s, job)
}

async fn check_ed_upload(s: &mut TcpStream) {
    let mut start = 0;
    while start < BLOCK {
        let (tag, code, data) = ed::read(s).await;
        let end = start + data.len().checked_sub(24).unwrap();
        assert!(end > start && end <= BLOCK);
        assert_eq!(
            ed::packet(tag, code, &data),
            ed::response(ed::digest(&LAST_ED), start as u32, &LAST_ED[start..end])
        );
        start = end;
    }
}

#[tokio::test(flavor = "multi_thread", worker_threads = 3)]
async fn shared_tokens_follow_three_downloads_then_two_uploads_and_one_slow_download() {
    let sites = Sites::new().await;
    let app = sites.open(settings()).await;
    let mut tasks = sites.add(&app, false).await;
    let m = app.management();
    let [h, b, e] = tasks.ids();
    let mut src = compete(&sites, &m).await;
    check_connections(&m, &tasks).await;

    // 只保留 HTTP 的任务级低速，BT 与 ED2K 可以一起使用共享额度。
    let slow = Scope::Task(h, Down);
    set_limit(&m, slow, rate(1, 1)).await;
    let before = m.limit(Scope::Combined).await.unwrap().usage.transferred;
    let begin = Instant::now();
    let cap = 128 * 1024;
    set_limit(&m, Scope::Combined, rate(cap, 4096)).await;
    assert_eq!(bt::read(&mut src.bt).await, [4, 0, 0, 0, 0]);
    assert_eq!(bt::read(&mut src.bt).await, [3]);
    assert_eq!(ed::read(&mut src.ed).await.1, 0x56);
    sites.announce("completed", &[]).await;
    tasks
        .states(
            rt::HttpState::Running,
            rt::BtState::Seeding,
            rt::Ed2kState::Sharing,
        )
        .await;
    let total = m.limit(Scope::Combined).await.unwrap().usage.transferred;
    assert!(total - before <= begin.elapsed().as_nanos() * u128::from(cap) / 1_000_000_000 + 1);
    assert_eq!(
        total - m.limit(slow).await.unwrap().usage.transferred,
        (2 * BLOCK) as u128
    );

    // 第二轮仍保留相同的 HTTP 连接，两个分享方向也必须从同一桶中取令牌。
    set_limit(&m, Scope::Combined, rate(1, 1)).await;
    for id in [b, e] {
        command(
            &app,
            Command::Policy(id, SharePolicy::Ratio(1.try_into().unwrap())),
        )
        .await;
    }
    bt::send(&mut src.bt, &[2]).await;
    assert_eq!(bt::read(&mut src.bt).await, [1]);
    bt::send(&mut src.bt, &bt::request(6, 0, 0, BLOCK as u32)).await;
    let (mut up, job) = request_ed(&tasks.ed).await;
    queued(&m, Scope::Combined, 3).await;
    assert_eq!(m.limit(Scope::Direction(Upload)).await.unwrap().waiting, 2);
    assert_eq!(m.limit(slow).await.unwrap().waiting, 1);
    assert_eq!(
        m.session().await.unwrap().active,
        Slots {
            downloads: 1,
            uploads: 2
        }
    );
    set_limit(&m, Scope::Combined, Limit::Unlimited).await;
    assert_eq!(bt::read(&mut src.bt).await, bt::piece(0, 0, &LAST_BT));
    check_ed_upload(&mut up).await;
    timeout(TIME, job).await.unwrap().unwrap().unwrap();
    sites.announce("stopped", &[]).await;
    tasks
        .states(
            rt::HttpState::Running,
            rt::BtState::Completed,
            rt::Ed2kState::Completed,
        )
        .await;
    for id in [b, e] {
        let t = m.snapshot(id).await.unwrap().task;
        assert_eq!((t.share, t.uploaded), (Share::TargetReached, BLOCK as u128));
    }

    set_limit(&m, slow, Limit::Unlimited).await;
    tasks
        .states(
            rt::HttpState::Completed,
            rt::BtState::Completed,
            rt::Ed2kState::Completed,
        )
        .await;
    for (scope, blocks) in [
        (Scope::Direction(Down), 3),
        (Scope::Direction(Upload), 2),
        (Scope::Combined, 5),
    ] {
        let end = m.limit(scope).await.unwrap();
        assert_eq!(
            (end.waiting, end.usage.held, end.usage.transferred),
            (0, 0, (blocks * BLOCK) as u128)
        );
    }
    for (file, bytes) in [("http", LAST_HTTP), ("bt", LAST_BT), ("ed", LAST_ED)] {
        assert_eq!(fs::read(sites.dir.path().join(file)).unwrap(), bytes);
    }
    app.shutdown().await.unwrap();
}

#[tokio::test]
async fn pause_one_remove_another_and_drain_the_last_token_waiter() {
    let sites = Sites::new().await;
    let app = sites.open(settings()).await;
    let mut tasks = sites.add(&app, false).await;
    let m = app.management();
    let mut src = compete(&sites, &m).await;
    let peer = m.connections(tasks.bt.id()).await.unwrap()[0].id;
    command(&app, Command::Pause(Target::Protocol(Bt))).await;
    // 已有正文在等待共享令牌。暂停归还窗口和排队名额，仅保留原来的物理连接。
    assert_eq!(
        bt::read(&mut src.bt).await,
        bt::request(8, 0, 0, BLOCK as u32)
    );
    assert_eq!(bt::read(&mut src.bt).await, [3]);
    queued(&m, Scope::Combined, 2).await;
    assert_eq!(m.connections(tasks.bt.id()).await.unwrap()[0].id, peer);
    assert_eq!(m.limit(Scope::Protocol(Bt, Down)).await.unwrap().waiting, 0);
    command(&app, Command::Remove(tasks.ed.id())).await;
    eof(&mut src.ed).await;
    queued(&m, Scope::Combined, 1).await;
    tasks
        .states(
            rt::HttpState::Running,
            rt::BtState::Paused,
            rt::Ed2kState::Removed,
        )
        .await;
    assert_eq!(
        m.limit(Scope::Protocol(Http, Down)).await.unwrap().waiting,
        1
    );
    command(&app, Command::Pause(Target::All)).await;
    eof(&mut src.web).await;
    tasks
        .states(
            rt::HttpState::Paused,
            rt::BtState::Paused,
            rt::Ed2kState::Removed,
        )
        .await;
    queued(&m, Scope::Combined, 0).await;
    let end = m.session().await.unwrap();
    assert_eq!((end.active.downloads, end.active.uploads), (0, 0));
    assert_eq!(end.windows, WindowUsage::default());
    assert_eq!(
        (
            end.network.connected,
            end.network.dialing,
            end.network.draining,
            end.network.streams
        ),
        (1, 0, 0, 1)
    );
    set_limit(&m, Scope::Combined, Limit::Unlimited).await;
    command(&app, Command::Resume(Target::All)).await;
    let mut s = sites.request().await;
    send_http(&mut s).await;
    tasks
        .states(
            rt::HttpState::Completed,
            rt::BtState::Paused,
            rt::Ed2kState::Removed,
        )
        .await;
    assert_eq!(fs::read(sites.dir.path().join("http")).unwrap(), LAST_HTTP);
    assert_eq!(m.connections(tasks.bt.id()).await.unwrap()[0].id, peer);
    app.shutdown().await.unwrap();
    eof(&mut src.bt).await;
}
