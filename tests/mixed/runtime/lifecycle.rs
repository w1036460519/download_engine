use super::*;

#[tokio::test]
async fn slow_tracker_does_not_delay_other_protocols_on_shutdown() {
    let sites = Sites::new().await;
    let app = sites.open(settings()).await;
    let mut tasks = sites.add(&app, false).await;
    let (mut web, mut bt, mut ed) =
        tokio::join!(sites.request(), sites.bt_socket(), sites.ed_socket());
    let manager = app.management();
    let stop = tokio::spawn(app.shutdown());
    let mut tracker = next(&sites.tracker).await;
    let head = timeout(TIME, tracker::head(&mut tracker)).await.unwrap();
    assert!(head.contains("event=stopped"), "{head}");
    // 先不回复 Tracker。其它协议的套接字必须能独立退出。
    tokio::join!(eof(&mut web), eof(&mut ed), eof(&mut bt));
    assert!(
        matches!(tracker.try_read(&mut [0]), Err(e) if e.kind() == io::ErrorKind::WouldBlock),
        "其它连接必须在 Tracker 停止等待结束前释放"
    );
    assert!(!stop.is_finished());
    tracker::write_reply(&mut tracker, &tracker::response(&[])).await;
    timeout(TIME, stop).await.unwrap().unwrap().unwrap();
    tasks
        .states(
            rt::HttpState::Closed,
            rt::BtState::Closed,
            rt::Ed2kState::Closed,
        )
        .await;
    assert!(matches!(manager.session().await, Err(Error::Closed)));
}

#[tokio::test]
async fn restore_refuses_foreign_task_ids_and_conflicting_rebinds_without_touching_paused_files() {
    let sites = Sites::new().await;
    let app = sites.open(settings()).await;
    let mut tasks = sites.add(&app, true).await;
    tasks
        .states(
            rt::HttpState::Paused,
            rt::BtState::Paused,
            rt::Ed2kState::Paused,
        )
        .await;
    let [h, b, e] = tasks.ids();
    let rule = rate(1024, 128);
    set_limit(&app.management(), Scope::Combined, rule).await;
    command(&app, Command::Policy(b, SharePolicy::StopOnCompletion)).await;
    command(
        &app,
        Command::Policy(e, SharePolicy::Ratio(3.try_into().unwrap())),
    )
    .await;
    app.shutdown().await.unwrap();

    let app = sites.open(settings()).await;
    let m = app.management();
    let cfg = Arc::new(bt_config());
    let ed = Arc::new(sites.ed_config());
    let out = sites.dir.path().join("ed");
    let url = sites.url();
    for id in [h, b, e] {
        if id != h {
            assert_eq!(app.http_state(id).await, Err(Error::Unsupported));
            assert!(matches!(
                app.restore_http(id, &url, DISK).await,
                Err(HttpError::Kernel(Error::InvalidInput))
            ));
        }
        if id != b {
            assert_eq!(app.bt_state(id).await, Err(Error::Unsupported));
            assert!(matches!(
                app.restore_bt(id, sites.source(true), cfg.clone()).await,
                Err(BtError::Kernel(Error::Unsupported))
            ));
        }
        if id != e {
            assert_eq!(app.ed2k_state(id).await, Err(Error::Unsupported));
            assert!(matches!(
                app.restore_ed2k(id, ed_link(), out.clone(), ed.clone())
                    .await,
                Err(Ed2kError::Kernel(Error::Unsupported))
            ));
        }
    }
    assert_eq!(
        app.http_state(h).await.unwrap(),
        rt::HttpState::AwaitingSource
    );
    assert_eq!(app.bt_state(b).await.unwrap(), rt::BtState::AwaitingSource);
    assert_eq!(
        app.ed2k_state(e).await.unwrap(),
        rt::Ed2kState::AwaitingSource
    );
    let (http, bt, ed_task) = tokio::join!(
        app.restore_http(h, &url, DISK),
        app.restore_bt(b, sites.source(true), cfg),
        app.restore_ed2k(e, ed_link(), out.clone(), ed),
    );
    let mut live = Tasks {
        http: http.unwrap(),
        bt: bt.unwrap(),
        ed: ed_task.unwrap(),
    };
    live.states(
        rt::HttpState::Paused,
        rt::BtState::Paused,
        rt::Ed2kState::Paused,
    )
    .await;
    assert_eq!(live.ids(), [h, b, e]);
    assert!(matches!(
        app.restore_http(h, &url, DiskId(2)).await,
        Err(HttpError::Kernel(Error::Conflict))
    ));
    assert!(matches!(
        app.restore_bt(b, sites.source(true), Arc::new(bt_config()))
            .await,
        Err(BtError::Kernel(Error::Conflict))
    ));
    assert!(matches!(
        app.restore_ed2k(e, ed_link(), out, Arc::new(sites.ed_config()))
            .await,
        Err(Ed2kError::Kernel(Error::Conflict))
    ));
    assert_eq!(m.limit(Scope::Combined).await.unwrap().current, rule);
    assert_eq!(
        m.snapshot(b).await.unwrap().task.policy,
        SharePolicy::StopOnCompletion
    );
    assert_eq!(
        m.snapshot(e).await.unwrap().task.policy,
        SharePolicy::Ratio(3.try_into().unwrap())
    );
    let all = m.list().await.unwrap();
    assert_eq!(all.len(), 3);
    assert!(
        all.iter()
            .all(|(_, t)| t.task.paused && t.task.written == 0)
    );
    assert_eq!(m.session().await.unwrap().network.recent_dials, 0);
    app.shutdown().await.unwrap();
}

#[tokio::test]
async fn network_rotation_restarts_all_three_without_spending_http_retry_budget() {
    let sites = Sites::new().await;
    let app = sites.open(settings()).await;
    let mut tasks = sites.add(&app, false).await;
    let (mut web, mut bt, mut ed) =
        tokio::join!(sites.request(), sites.bt_socket(), sites.ed_socket());
    let manager = app.management();
    let old = manager.session().await.unwrap().network.epoch;
    let new = app.network_changed().unwrap();
    assert_ne!(old, new);
    tokio::join!(eof(&mut web), eof(&mut bt), eof(&mut ed));
    let _fresh = tokio::join!(sites.request(), sites.bt_socket(), sites.ed_socket());
    tasks
        .states(
            rt::HttpState::Running,
            rt::BtState::Downloading,
            rt::Ed2kState::Downloading,
        )
        .await;
    assert_eq!(manager.session().await.unwrap().network.epoch, new);
    let (closed, ()) = tokio::join!(app.shutdown(), sites.announce("stopped", &[]));
    closed.unwrap();
}

#[tokio::test]
async fn rotation_between_http_resolution_and_admission_revalidates_the_address() {
    rotate_before_admission(true).await;
}

#[tokio::test]
async fn new_address_policy_can_reject_the_rotated_http_attempt_before_any_dial() {
    rotate_before_admission(false).await;
}

async fn rotate_before_admission(allow_new: bool) {
    use std::sync::{
        OnceLock, Weak,
        atomic::{AtomicUsize, Ordering},
    };
    let sites = Sites::new().await;
    let mut cfg = settings();
    let owner = Arc::new(OnceLock::<Weak<rt::Runtime>>::new());
    let handle = owner.clone();
    let checks = Arc::new(AtomicUsize::new(0));
    let count = checks.clone();
    let expected = sites.web.local_addr().unwrap();
    cfg.http = Client::new(download_kernel::http::Config {
        policy: Arc::new(move |url, addr| {
            if url.host_str() != Some("127.0.0.1") || addr.is_some_and(|a| a != expected) {
                return false;
            }
            // 在第一轮完成解析、尚未把地址登记到网络层时，恰好切换网络。
            if addr.is_some() {
                if count.fetch_add(1, Ordering::SeqCst) != 0 {
                    return allow_new;
                }
                handle
                    .get()
                    .unwrap()
                    .upgrade()
                    .unwrap()
                    .network_changed()
                    .unwrap();
            }
            true
        }),
        ..http::config()
    })
    .unwrap();
    assert_eq!(cfg.retry.max_retries, 0);
    let app = Arc::new(sites.open(cfg).await);
    owner.set(Arc::downgrade(&app)).unwrap();
    let mut task = app
        .add_http(&sites.url(), sites.dir.path().join("http"), DISK, false)
        .await
        .unwrap();
    if !allow_new {
        let state = timeout(
            TIME,
            task.wait_for(|s| matches!(s, rt::HttpState::Failed(_))),
        )
        .await
        .unwrap()
        .unwrap();
        assert_eq!(state, rt::HttpState::Failed(HttpError::Policy));
        assert!(checks.load(Ordering::SeqCst) >= 2);
        assert_eq!(
            app.management()
                .session()
                .await
                .unwrap()
                .network
                .recent_dials,
            0
        );
        Arc::into_inner(app).unwrap().shutdown().await.unwrap();
        return;
    }
    let mut s = tokio::select! {
        s=sites.request()=>s,
        r=task.wait_for(|s|matches!(s,rt::HttpState::Failed(_)))=>panic!("换网用掉了 HTTP 失败预算，{r:?}"),
    };
    assert!(checks.load(Ordering::SeqCst) >= 2);
    assert_eq!(
        app.management()
            .session()
            .await
            .unwrap()
            .network
            .recent_dials,
        1
    );
    s.write_all(b"HTTP/1.1 200 OK\r\nContent-Length: 4\r\n\r\ndata")
        .await
        .unwrap();
    timeout(TIME, task.wait_for(|s| *s == rt::HttpState::Completed))
        .await
        .unwrap()
        .unwrap();
    Arc::into_inner(app).unwrap().shutdown().await.unwrap();
}
