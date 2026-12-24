//! 查源、去重与授权撤销均通过实际 Server 连接验证。
use super::*;
use download_kernel::network::NetworkError;
use std::sync::atomic::{AtomicBool, Ordering};

#[tokio::test]
async fn filtered_sources_drive_a_real_download_and_only_verified_files_are_offered() {
    let f = Fixture::new().await;
    let data = b"server to peer";
    let hash = digest(data);
    let task = f.small(data).await;
    let (server, peer) = (listen().await, listen().await);
    let client = Client::start(&f.h, settings(&server)).await.unwrap();
    let mut s = authorized(&server, &client, 0x111).await;
    // 仅启动服务不会泄露引擎内的任务。
    quiet(&mut s).await;
    let enabled = Arc::new(AtomicBool::new(true));
    let allow = enabled.clone();
    let tracked = client
        .track(
            &task,
            Arc::new(move |addr| addr.ip().is_loopback() && allow.load(Ordering::Acquire)),
        )
        .await
        .unwrap();
    query(&mut s, hash, data.len() as u32).await;
    let high = ([127, 0, 0, 1], address(&peer).port());
    let mut frames = found([3; 16], &[high]);
    frames.extend(found(
        hash,
        &[
            high,
            high,
            ([127, 0, 0, 1], 0),
            ([192, 0, 2, 8], 4444),
            ([42, 0, 0, 0], 4662),
            ([77, 0, 0, 0], 5555),
            ([0; 4], 1),
            ([127, 0, 0, 1], address(&server).port()),
        ],
    ));
    for bytes in frames.chunks(4) {
        s.write_all(bytes).await.unwrap();
    }
    let r = report(&tracked, |r| r.answered.is_some()).await;
    assert!(!r.querying);
    assert_eq!(r.peers.len(), 2);
    assert_eq!(r.peers[0].endpoint(), Endpoint::Direct(address(&peer)));
    assert_eq!(
        r.peers[1].endpoint(),
        Endpoint::LowId {
            server: address(&server),
            id: 77,
            port: 5555
        }
    );
    let deadline = Instant::now() + common::TIME;
    assert_eq!(
        tracked.connect(&r.peers[1], config(), deadline).await,
        Err(Ed2kError::Capability)
    );
    enabled.store(false, Ordering::Release);
    assert_eq!(
        tracked.connect(&r.peers[0], config(), deadline).await,
        Err(Ed2kError::Network(NetworkError::Policy))
    );
    assert_eq!(f.h.network().usage().recent_dials, 1);
    enabled.store(true, Ordering::Release);
    let (got, ()) = tokio::join!(tracked.connect(&r.peers[0], config(), deadline), async {
        let (mut p, _) = timeout(common::TIME, peer.accept()).await.unwrap().unwrap();
        assert_eq!(read(&mut p).await.1, 1);
        p.write_all(&hello(true)).await.unwrap();
        identify(&mut p, hash).await;
        assert_eq!(read(&mut p).await.1, 0x54);
        p.write_all(&packet(BASE, 0x55, &[])).await.unwrap();
        assert_eq!(read(&mut p).await.1, 0x47);
        quiet(&mut s).await;
        p.write_all(&response(hash, 0, data)).await.unwrap();
        assert_eq!(read(&mut p).await.1, 0x56);
    });
    got.unwrap();
    assert_eq!(f.bytes(), data);
    let (tag, op, body) = read(&mut s).await;
    assert_eq!((tag, op), (BASE, 0x15));
    assert_eq!(&body[4..20], hash);
    assert_eq!(&body[20..26], [0xfb; 6]);
    let r = tracked.report().unwrap();
    assert_eq!(r.published, Some(Publication::Complete));
    assert!(r.peers.is_empty());
    assert_eq!(f.h.snapshot(task.id()).await.unwrap().task.uploaded, 0);
    client.shutdown().await;
    f.close().await;
}

#[tokio::test]
async fn shared_hash_one_query_per_session_with_independent_task_grants() {
    let f = Fixture::new().await;
    let other = Fixture::new().await;
    let hash = digest(b"pair");
    let a = f.small(b"pair").await;
    let b = Link::parse(&url(4, hash))
        .unwrap()
        .add(&f.h, f.dir.path().join("other"), false)
        .await
        .unwrap();
    let wrong = other.small(b"pair").await;
    let mismatch = Link::parse(&url(9, hash))
        .unwrap()
        .add(&f.h, f.dir.path().join("wrong"), false)
        .await
        .unwrap();
    let l = listen().await;
    let c = Client::start(&f.h, settings(&l)).await.unwrap();
    let ta = c.track(&a, local()).await.unwrap();
    let tb = c.track(&b, local()).await.unwrap();
    for invalid in [&a, &wrong, &mismatch] {
        assert!(matches!(
            c.track(invalid, local()).await,
            Err(Ed2kError::Kernel(Error::Conflict))
        ));
    }
    let mut s = authorized(&l, &c, 0).await;
    query(&mut s, hash, 4).await;
    quiet(&mut s).await;
    command(&f, Command::Pause(Target::Task(a.id()))).await;
    s.write_all(&found(hash, &[([127, 0, 0, 1], 12345)]))
        .await
        .unwrap();
    let r = report(&tb, |r| r.answered.is_some()).await;
    assert_eq!(r.peers.len(), 1);
    assert!(ta.report().unwrap().peers.is_empty());
    command(&f, Command::Resume(Target::Task(a.id()))).await;
    f.h.management().prepare_task(a.id()).await.unwrap();
    let old = ta.report().unwrap().peers.pop().unwrap();
    assert!(
        tb.connect(&old, config(), Instant::now() + TIME)
            .await
            .is_err()
    );
    command(&f, Command::Remove(a.id())).await;
    assert!(
        ta.connect(&old, config(), Instant::now() + TIME)
            .await
            .is_err()
    );
    assert_eq!(tb.report().unwrap().peers.len(), 1);
    quiet(&mut s).await;
    c.shutdown().await;
    other.close().await;
    f.close().await;
}

#[tokio::test]
async fn stale_reply_after_pause_or_readd_cannot_fill_the_new_request() {
    let f = Fixture::new().await;
    let hash = digest(b"one");
    let task = f.small(b"one").await;
    command(&f, Command::Pause(Target::Task(task.id()))).await;
    let l = listen().await;
    let c = Client::start(&f.h, settings(&l)).await.unwrap();
    let tracked = c.track(&task, local()).await.unwrap();
    let mut s = authorized(&l, &c, 1).await;
    quiet(&mut s).await;
    command(&f, Command::Resume(Target::Task(task.id()))).await;
    f.h.management().prepare_task(task.id()).await.unwrap();
    query(&mut s, hash, 3).await;
    command(&f, Command::Pause(Target::Task(task.id()))).await;
    command(&f, Command::Resume(Target::Task(task.id()))).await;
    f.h.management().prepare_task(task.id()).await.unwrap();
    quiet(&mut s).await;
    let stale = found(hash, &[([127, 0, 0, 1], 1234)]);
    s.write_all(&stale).await.unwrap();
    query(&mut s, hash, 3).await;
    assert!(tracked.report().unwrap().peers.is_empty());
    command(&f, Command::Remove(task.id())).await;
    // Remove 保留原输出，新实例使用独立目标，不能覆盖用户文件。
    let next = Link::parse(&url(3, hash))
        .unwrap()
        .add(&f.h, f.dir.path().join("out-2"), false)
        .await
        .unwrap();
    assert_ne!(next.id(), task.id());
    let new = c.track(&next, local()).await.unwrap();
    s.write_all(&stale).await.unwrap();
    query(&mut s, hash, 3).await;
    assert!(new.report().unwrap().answered.is_none());
    s.write_all(&found(hash, &[])).await.unwrap();
    assert!(
        report(&new, |r| r.answered.is_some())
            .await
            .peers
            .is_empty()
    );
    s.write_all(&stale).await.unwrap();
    quiet(&mut s).await;
    assert!(new.report().unwrap().peers.is_empty());
    c.shutdown().await;
    f.close().await;
}

#[tokio::test]
async fn budget_survives_relogin_and_new_files_precede_periodic_reasks() {
    let f = Fixture::new().await;
    let l = listen().await;
    let c = Client::start(&f.h, settings(&l)).await.unwrap();
    let mut s = authorized(&l, &c, 1).await;
    let mut active = vec![];
    for n in 1..=6u8 {
        let hash = [n; 16];
        let t = Link::parse(&url(1, hash))
            .unwrap()
            .add(&f.h, f.dir.path().join(n.to_string()), false)
            .await
            .unwrap();
        active.push(c.track(&t, local()).await.unwrap());
        if n < 6 {
            query(&mut s, hash, 1).await;
        }
    }
    quiet(&mut s).await;
    elapse(21).await;
    query(&mut s, [6; 16], 1).await;
    s.write_all(&found([1; 16], &[([127, 0, 0, 1], 4321)]))
        .await
        .unwrap();
    let old = report(&active[0], |r| r.answered.is_some()).await;
    drop(s);
    wait(&c, |s| matches!(s, State::Waiting { .. })).await;
    assert!(active[0].report().unwrap().peers.is_empty());
    elapse(16).await;
    let mut s = authorized(&l, &c, 1).await;
    assert_ne!(old.generation, active[0].report().unwrap().generation);
    assert!(
        active[0]
            .connect(&old.peers[0], config(), Instant::now() + TIME)
            .await
            .is_err()
    );
    quiet(&mut s).await;
    elapse(20).await;
    query(&mut s, [1; 16], 1).await;
    active.truncate(1);
    quiet(&mut s).await;
    elapse(801).await;
    query(&mut s, [1; 16], 1).await;
    c.shutdown().await;
    f.close().await;
}

#[tokio::test]
async fn unsolicited_partial_frame_cannot_become_a_reply_during_registration() {
    let f = Fixture::new().await;
    let t = f.small(b"abc").await;
    let l = listen().await;
    let c = Client::start(&f.h, settings(&l)).await.unwrap();
    let mut s = authorized(&l, &c, 1).await;
    let hash = digest(b"abc");
    let frame = found(hash, &[([127, 0, 0, 1], 4321)]);
    s.write_all(&frame[..6]).await.unwrap();
    timeout(common::TIME, async {
        while f.h.bandwidth().control_usage(Down).messages.transferred < 2 {
            tokio::task::yield_now().await;
        }
    })
    .await
    .unwrap();
    let tracking = c.track(&t, local()).await.unwrap();
    query(&mut s, hash, 3).await;
    s.write_all(&frame[6..]).await.unwrap();
    s.write_all(&found(hash, &[])).await.unwrap();
    let r = report(&tracking, |r| r.answered.is_some()).await;
    assert!(r.peers.is_empty());
    assert!(!r.querying);
    c.shutdown().await;
    f.close().await;
}

#[tokio::test]
async fn server_and_sx_merge_the_endpoint_but_keep_distinct_grants() {
    use download_kernel::ed2k::Origin;
    let f = Fixture::new().await;
    let task = f.small(b"pair").await;
    let hash = digest(b"pair");
    let peer = listen().await;
    let sx = task
        .source_exchange(config(), Arc::new(|a| a.ip().is_loopback()))
        .await
        .unwrap();
    crate::sources::refer(&task, hash, address(&peer), 7).await;
    let server = listen().await;
    let client = Client::start(&f.h, settings(&server)).await.unwrap();
    let mut socket = authorized(&server, &client, 0x111).await;
    let tracked = client
        .track(&task, Arc::new(|a| a.ip().is_loopback()))
        .await
        .unwrap();
    query(&mut socket, hash, 4).await;
    socket
        .write_all(&found(
            hash,
            &[
                ([127, 0, 0, 1], address(&peer).port()),
                ([22, 0, 0, 0], 4662),
            ],
        ))
        .await
        .unwrap();
    report(&tracked, |r| r.peers.len() == 2).await;
    let cfg = Config {
        expected_user: None,
        ..config()
    };
    let mut peers = task.candidates(cfg, Some(&tracked), None).unwrap();
    assert_eq!(peers.len(), 1);
    let item = peers.pop().unwrap();
    assert_eq!(item.origins(), [Origin::Server, Origin::Exchange]);
    // 普通 Server 来源不可遮住仍有效的 SX 强制混淆选项。撤销 SX 后保留独立的 Server 授权。
    let disabled = Config {
        crypt: download_kernel::ed2k::PeerCrypt::Disabled,
        ..cfg
    };
    let strict = task
        .candidates(disabled, Some(&tracked), None)
        .unwrap()
        .pop()
        .unwrap();
    let before = f.h.network().usage().recent_dials;
    assert_eq!(
        strict.connect(Instant::now() + TIME).await,
        Err(Ed2kError::Capability)
    );
    assert_eq!(f.h.network().usage().recent_dials, before);
    let another = task
        .candidates(cfg, Some(&tracked), None)
        .unwrap()
        .pop()
        .unwrap();
    drop(sx);
    assert_eq!(item.origins(), [Origin::Server]);
    // SX 引荐的用户是 3。撤销后只按独立 Server 记录核对，不能把旧身份写死到合并候选。
    let (result, ()) = tokio::join!(another.connect(Instant::now() + TIME), async {
        let (mut socket, _) = timeout(TIME, peer.accept()).await.unwrap().unwrap();
        assert_eq!(read(&mut socket).await.1, 1);
        socket.write_all(&hello(true)).await.unwrap();
        assert_eq!(read(&mut socket).await, (BASE, 0x58, hash.to_vec()));
    });
    assert_eq!(result, Err(Ed2kError::Io(io::ErrorKind::UnexpectedEof)));
    drop(tracked);
    assert!(item.origins().is_empty());
    assert_eq!(
        item.connect(Instant::now() + TIME).await.unwrap_err(),
        Ed2kError::Network(NetworkError::Policy)
    );
    client.shutdown().await;
    f.close().await;
}

#[tokio::test]
async fn silent_query_and_empty_answer_have_distinct_diagnostics_without_early_reask() {
    let log = download_kernel::ed2k::Ed2kLog::default();
    log.attach_worker();
    let f = Fixture::new().await;
    let task = f.small(b"private-file").await;
    let hash = digest(b"private-file");
    let server = listen().await;
    let client = Client::start(&f.h, settings(&server)).await.unwrap();
    let mut socket = authorized(&server, &client, 1).await;
    let tracked = client.track(&task, local()).await.unwrap();
    query(&mut socket, hash, 12).await;
    elapse(31).await;
    quiet(&mut socket).await;
    let events = serde_json::to_value(log.drain()).unwrap();
    let events = events.as_array().unwrap();
    assert!(events.iter().any(|e| e["op"] == "query_timeout"
        && e["task"] == task.id().sequence()
        && e["warn"] == true));
    assert!(!events.iter().any(|e| e["op"] == "sources"));
    elapse(770).await;
    query(&mut socket, hash, 12).await;
    socket.write_all(&found(hash, &[])).await.unwrap();
    report(&tracked, |r| r.answered.is_some()).await;
    let events = serde_json::to_value(log.drain()).unwrap();
    assert!(events.as_array().unwrap().iter().any(|e| {
        e["op"] == "sources"
            && e["detail"]
                .as_str()
                .unwrap()
                .contains("received=0 candidates=0")
    }));
    for private in ["private-file", "127.0.0.1", &hex::encode(hash)] {
        assert!(!events.to_string().contains(private));
    }
    client.shutdown().await;
    f.close().await;
}
