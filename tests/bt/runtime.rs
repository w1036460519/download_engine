//! 只经应用入口添加任务。在独立回环端检查实际通告、握手和正文。
use super::*;
#[path = "runtime/transfer.rs"]
mod transfer;
use download_kernel::{
    Error, Limit, Protocol, SharePolicy,
    bt::{Magnet, Swarm, tracker::Client},
    runtime::{BtConfig, BtDht, BtSource, BtState, BtTask, Runtime},
};
use std::sync::Arc;
use tracker::{compact, endpoint, reply, response, server};

#[path = "../common/runtime.rs"]
mod app;
use app::command;
async fn open(dir: &TempDir) -> Runtime {
    let config = app::settings(
        common::limits(),
        WindowConfig {
            requests: 16,
            task_requests: 8,
            bytes: 128 * 1024,
            disk_jobs: 8,
            disk_high: 65536,
            disk_low: 32768,
        },
        TIME,
    );
    Runtime::open_trial(config, dir.path()).await.unwrap()
}
fn settings() -> BtConfig {
    BtConfig {
        connection: config(),
        tracker: Some(Client::new(tracker::settings()).unwrap()),
        dht: None,
        pex: None,
        utp: None,
        session_timeout: TIME,
    }
}
fn files(dir: &TempDir, length: u64) -> Vec<Entry> {
    vec![Entry::Selected {
        path: dir.path().join("out"),
        length,
        share: true,
    }]
}
fn source(dir: &TempDir, site: &TcpListener, private: bool) -> BtSource {
    BtSource::Torrent {
        torrent: tracker::torrent(&[endpoint(site)], private),
        entries: files(dir, 4),
    }
}
async fn wait(task: &mut BtTask, state: BtState) {
    let result = timeout(
        TIME,
        task.wait_for(|s| *s == state || matches!(s, BtState::Failed(_))),
    )
    .await;
    assert!(
        matches!(result,Ok(Ok(s)) if s==state),
        "expected {state:?}, got {:?}, {:?}",
        task.state(),
        task.last_error()
    );
}
async fn quiet(l: &TcpListener) {
    assert!(
        timeout(Duration::from_millis(45), l.accept())
            .await
            .is_err()
    );
}
async fn announce(site: &TcpListener, peer: &TcpListener) -> String {
    let mut list = compact(peer.local_addr().unwrap());
    list.extend_from_within(..);
    let head = reply(site, &response(&list)).await;
    assert!(head.contains("event=started"), "{head}");
    head
}
async fn socket(listener: &TcpListener, hash: [u8; 20]) -> TcpStream {
    timeout(TIME, async {
        let (mut s, _) = listener.accept().await.unwrap();
        let mut buf = [0; 68];
        s.read_exact(&mut buf).await.unwrap();
        assert_eq!(buf.as_slice(), extended(hash, OUR));
        s.write_all(&handshake(hash, THEIR)).await.unwrap();
        s
    })
    .await
    .unwrap()
}
async fn download(s: &mut TcpStream) {
    start(s, 0x80, 0).await;
    assert_eq!(read(s).await, request(6, 0, 0, 4));
    send(s, &piece(0, 0, b"data")).await;
    assert_eq!(read(s).await, [4, 0, 0, 0, 0]);
    assert_eq!(read(s).await, [3]);
}
async fn finished(site: &TcpListener) {
    let head = reply(site, &response(&[])).await;
    assert!(
        head.contains("event=completed")
            && head.contains("left=0&")
            && head.contains("trackerid=A%2B%26"),
        "{head}"
    );
}
async fn stopped(site: &TcpListener) {
    let head = reply(site, &response(&[])).await;
    assert!(head.contains("event=stopped"), "{head}");
}

#[tokio::test]
async fn private_download_stays_on_one_socket_then_ratio_stops_exactly_once() {
    let dir = tempfile::tempdir().unwrap();
    let app = open(&dir).await;
    let (site, remote) = (server().await, server().await);
    let cfg = Arc::new(settings());
    let mut task = app
        .add_bt(source(&dir, &site, true), cfg.clone(), false)
        .await
        .unwrap();
    let id = task.id();
    assert_eq!(
        id,
        app.add_bt(source(&dir, &site, true), cfg, true)
            .await
            .unwrap()
            .id()
    );
    assert!(announce(&site, &remote).await.contains("left=4&"));
    let hash = tracker::torrent(&[endpoint(&site)], true).info_hash();
    let mut s = socket(&remote, hash).await;
    download(&mut s).await;
    finished(&site).await;
    wait(&mut task, BtState::Seeding).await;
    assert_eq!(
        app.management().snapshot(id).await.unwrap().task.policy,
        SharePolicy::Unlimited
    );
    quiet(&remote).await;
    send(&mut s, &[2]).await;
    assert_eq!(read(&mut s).await, [1]);
    command(
        &app,
        Command::Policy(id, SharePolicy::Ratio(3.try_into().unwrap())),
    )
    .await;
    for _ in 0..3 {
        send(&mut s, &request(6, 0, 0, 4)).await;
        assert_eq!(read(&mut s).await, piece(0, 0, b"data"));
    }
    stopped(&site).await;
    wait(&mut task, BtState::Completed).await;
    let state = app.management().snapshot(id).await.unwrap().task;
    assert_eq!((state.uploaded, state.share), (12, Share::TargetReached));
    assert_eq!(fs::read(dir.path().join("out")).unwrap(), b"data");
    app.shutdown().await.unwrap();
    quiet(&site).await;
}

#[tokio::test]
async fn shutdown_during_pending_stop_does_not_announce_twice() {
    let dir = tempfile::tempdir().unwrap();
    let app = open(&dir).await;
    let (site, remote) = (server().await, server().await);
    let mut task = app
        .add_bt(source(&dir, &site, true), Arc::new(settings()), false)
        .await
        .unwrap();
    announce(&site, &remote).await;
    let hash = tracker::torrent(&[endpoint(&site)], true).info_hash();
    let mut peer = socket(&remote, hash).await;
    download(&mut peer).await;
    finished(&site).await;
    wait(&mut task, BtState::Seeding).await;
    command(&app, Command::Sharing(task.id(), false)).await;

    // 确认 Tracker 已经收到停止事件，保留未回复的连接，强制退出与停止通告重叠。
    timeout(TIME, async {
        let (mut pending, _) = site.accept().await.unwrap();
        let first = tracker::head(&mut pending).await;
        assert!(first.contains("event=stopped"), "{first}");
        tokio::select! {
            result = app.shutdown() => result.unwrap(),
            second = site.accept() => {
                let (mut s, _) = second.unwrap();
                panic!("退出期间又发起了通告，{}", tracker::head(&mut s).await);
            }
        }
        quiet(&site).await;
    })
    .await
    .unwrap();
}

#[tokio::test]
async fn gates_reuse_announce_until_network_rotation_and_removal_blocks_late_results() {
    let dir = tempfile::tempdir().unwrap();
    let app = open(&dir).await;
    let (site, remote) = (server().await, server().await);
    let cfg = Arc::new(settings());
    let mut task = app
        .add_bt(source(&dir, &site, false), cfg.clone(), true)
        .await
        .unwrap();
    let id = task.id();
    wait(&mut task, BtState::Paused).await;
    let scope = Scope::Protocol(Protocol::Bt, Down);
    command(
        &app,
        Command::SetLimit {
            scope,
            expected: None,
            limit: Limit::Blocked,
        },
    )
    .await;
    command(&app, Command::Resume(Target::Task(id))).await;
    wait(&mut task, BtState::Blocked).await;
    quiet(&site).await;
    let version = app
        .management()
        .limit(scope)
        .await
        .unwrap()
        .saved
        .unwrap()
        .revision;
    command(
        &app,
        Command::SetLimit {
            scope,
            expected: Some(version),
            limit: Limit::Unlimited,
        },
    )
    .await;
    announce(&site, &remote).await;
    let hash = tracker::torrent(&[endpoint(&site)], false).info_hash();
    let mut s = socket(&remote, hash).await;
    assert_eq!(read(&mut s).await, [5, 0]);
    command(&app, Command::Pause(Target::Protocol(Protocol::Bt))).await;
    wait(&mut task, BtState::Paused).await;
    assert_eq!(timeout(TIME, s.read(&mut [0])).await.unwrap().unwrap(), 0);
    command(&app, Command::Resume(Target::Protocol(Protocol::Bt))).await;
    let mut second = socket(&remote, hash).await;
    assert_eq!(read(&mut second).await, [5, 0]);
    quiet(&site).await;
    app.set_online(false).await.unwrap();
    wait(&mut task, BtState::Offline).await;
    app.set_online(true).await.unwrap();
    let (mut delayed, _) = timeout(TIME, site.accept()).await.unwrap().unwrap();
    let mut byte = [0];
    delayed.read_exact(&mut byte).await.unwrap();
    command(&app, Command::Remove(id)).await;
    wait(&mut task, BtState::Removed).await;
    let _ = delayed
        .write_all(b"HTTP/1.1 200 OK\r\nContent-Length: 0\r\n\r\n")
        .await;
    quiet(&remote).await;
    assert!(matches!(
        app.restore_bt(id, source(&dir, &site, false), cfg).await,
        Err(BtError::Kernel(Error::Missing))
    ));
    assert!(app.management().task_ids().await.unwrap().is_empty());
    app.shutdown().await.unwrap();
}

#[tokio::test]
async fn magnet_waits_for_authorization_keeps_tracker_and_restores_a_seed_without_completed() {
    let dir = tempfile::tempdir().unwrap();
    let app = open(&dir).await;
    let (site, remote) = (server().await, server().await);
    let cfg = Arc::new(settings());
    let raw = single(b"data", 4);
    let info = &raw[7..raw.len() - 1];
    let hash: [u8; 20] = Sha1::digest(info).into();
    let uri = format!(
        "magnet:?xt=urn:btih:{}&tr=http://{}/announce",
        hex::encode(hash),
        site.local_addr().unwrap()
    );
    let magnet = || Magnet::parse(&uri).unwrap();
    let mut task = app
        .add_bt(
            BtSource::PublicMagnet {
                magnet: magnet(),
                directory: dir.path().into(),
            },
            cfg.clone(),
            false,
        )
        .await
        .unwrap();
    let id = task.id();
    assert!(announce(&site, &remote).await.contains("left=1&"));
    let mut s = magnet::wire::handshake_on(&remote, hash).await;
    send(&mut s, &magnet::wire::greeting(7, info.len())).await;
    assert_eq!(read(&mut s).await, b"\x14\x07d8:msg_typei0e5:piecei0ee");
    send(&mut s, &magnet::wire::body(0, info.len(), info)).await;
    wait(&mut task, BtState::AwaitingLayout).await;
    let metadata = task.metainfo().unwrap();
    assert_eq!(&*metadata, raw);
    assert_eq!(task.bind_files(files(&dir, 3)).await, Err(BtError::Layout));
    assert!(!dir.path().join("out").exists());
    quiet(&remote).await;
    let (first, second) = timeout(TIME, async {
        tokio::join!(
            task.bind_files(files(&dir, 4)),
            task.bind_files(files(&dir, 4))
        )
    })
    .await
    .unwrap();
    assert!(first.is_ok() ^ second.is_ok());
    let mut wire = socket(&remote, hash).await;
    download(&mut wire).await;
    finished(&site).await;
    wait(&mut task, BtState::Seeding).await;
    assert!(task.metainfo().is_none());
    let (result, ()) = tokio::join!(app.shutdown(), stopped(&site));
    result.unwrap();
    assert_eq!(task.state(), BtState::Closed);

    let app = open(&dir).await;
    assert_eq!(app.bt_state(id).await.unwrap(), BtState::AwaitingSource);
    let saved = |m| BtSource::BoundMagnet {
        magnet: m,
        directory: dir.path().into(),
        torrent: Box::new(Torrent::parse(&metadata).unwrap()),
        entries: files(&dir, 4),
    };
    let wrong = Magnet::parse(&(uri.clone() + "&dn=other")).unwrap();
    assert!(matches!(
        app.restore_bt(id, saved(wrong), cfg.clone()).await,
        Err(BtError::Kernel(Error::Conflict))
    ));
    quiet(&site).await;
    let mut restored = app.restore_bt(id, saved(magnet()), cfg).await.unwrap();
    assert!(announce(&site, &remote).await.contains("left=0&"));
    wait(&mut restored, BtState::Seeding).await;
    let mut s = socket(&remote, hash).await;
    assert_eq!(read(&mut s).await, [5, 0x80]);
    send(&mut s, &[2]).await;
    assert_eq!(read(&mut s).await, [1]);
    send(&mut s, &request(6, 0, 0, 4)).await;
    assert_eq!(read(&mut s).await, piece(0, 0, b"data"));
    command(&app, Command::Sharing(id, false)).await;
    stopped(&site).await;
    wait(&mut restored, BtState::Completed).await;
    quiet(&site).await;
    app.shutdown().await.unwrap();
}

#[tokio::test]
async fn private_tasks_reject_public_discovery_before_file_creation() {
    let dir = tempfile::tempdir().unwrap();
    let app = open(&dir).await;
    let site = server().await;
    let cfg = BtConfig {
        pex: Some(pex::settings()),
        ..settings()
    };
    assert!(matches!(
        app.add_bt(source(&dir, &site, true), Arc::new(cfg), false)
            .await,
        Err(BtError::Private)
    ));
    assert!(!dir.path().join("out").exists());
    assert!(app.management().task_ids().await.unwrap().is_empty());
    app.shutdown().await.unwrap();
}

#[tokio::test]
async fn pure_v2_dht_only_magnet_requires_mse_and_downloads_verified_layers() {
    let dir = tempfile::tempdir().unwrap();
    let app = open(&dir).await;
    let router = Fixture::new().await;
    let relay = dht::node(&router, vec![], 6100).await;
    let f = Fixture::new().await;
    let (seed, data) = v2::dht_seed(&f).await;
    let listener = server().await;
    let port = listener.local_addr().unwrap().port();
    let publisher = dht::node(&f, vec![relay.local_addr()], port).await;
    let mut upload = publisher.session(&seed, Swarm::V2).unwrap();
    assert_eq!(
        upload.next(Instant::now() + TIME).await.unwrap().announced,
        1
    );
    let cfg = Arc::new(BtConfig {
        connection: Config {
            peer_id: THEIR,
            expected_peer: Some(OUR),
            ..mse::required()
        },
        tracker: None,
        dht: Some(Arc::new(BtDht::new(
            dht::local(),
            dht::settings(
                vec![publisher.local_addr()],
                if port == 6200 { 6201 } else { 6200 },
            ),
        ))),
        ..settings()
    });
    let uri = format!(
        "magnet:?xt=urn:btmh:1220{}",
        hex::encode(seed.torrent().info_hash_v2().unwrap())
    );
    let mut task = app
        .add_bt(
            BtSource::PublicMagnet {
                magnet: Magnet::parse(&uri).unwrap(),
                directory: dir.path().into(),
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
    let serve = || async {
        let (s, _) = timeout(TIME, listener.accept()).await.unwrap().unwrap();
        seed.accept(s, mse::required(), Instant::now() + TIME)
            .await
            .unwrap();
    };
    let ((), ()) = tokio::join!(serve(), wait(&mut task, BtState::AwaitingLayout));
    let torrent = Torrent::parse(&task.metainfo().unwrap()).unwrap();
    assert_eq!(torrent.info_hash_v2(), seed.torrent().info_hash_v2());
    task.bind_files(files(&dir, data.len() as u64))
        .await
        .unwrap();
    let ((), ()) = tokio::join!(serve(), wait(&mut task, BtState::Completed));
    assert_eq!(fs::read(dir.path().join("out")).unwrap(), data);
    assert_eq!(
        app.management()
            .snapshot(task.id())
            .await
            .unwrap()
            .task
            .share,
        Share::TargetReached
    );
    app.shutdown().await.unwrap();
    publisher.shutdown().await;
    relay.shutdown().await;
    f.close().await;
    router.close().await;
}
