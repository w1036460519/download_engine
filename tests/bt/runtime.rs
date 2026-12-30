//! 只经应用入口添加任务。在独立回环端检查实际通告、握手和正文。
use super::*;
#[path = "runtime/holepunch.rs"]
mod holepunch;
#[path = "runtime/holepunch_relay.rs"]
mod holepunch_relay;
#[path = "runtime/peer_lifecycle.rs"]
mod peer_lifecycle;
#[path = "runtime/pex_priority.rs"]
mod pex_priority;
#[path = "runtime/tracker_resume.rs"]
mod tracker_resume;
#[path = "runtime/transfer.rs"]
mod transfer;
use download_kernel::{
    Error, Limit, Protocol, SharePolicy,
    bt::{Magnet, tracker::Client},
    runtime::{BtConfig, BtDht, BtSource, BtState, BtTask, Runtime},
};
use std::sync::Arc;
use tracker::{compact, endpoint, reply, response, server};

#[path = "../common/runtime.rs"]
mod app;
use app::command;

// 仅推进时钟，回环套接字的实际收发仍使用正常时钟。
async fn advance_peer_clock(seconds: u64) {
    tokio::time::pause();
    tokio::time::advance(Duration::from_secs(seconds)).await;
    tokio::time::resume();
}

pub(crate) async fn open(dir: &TempDir) -> Runtime {
    open_with_sources(dir, common::limits().sources).await
}

async fn open_with_sources(dir: &TempDir, sources: usize) -> Runtime {
    let mut limits = common::limits();
    limits.inbound = 4;
    limits.sources = sources;
    open_with_limits(dir, limits).await
}

async fn open_with_limits(dir: &TempDir, limits: download_kernel::network::Limits) -> Runtime {
    Runtime::open_trial(runtime_config(limits), dir.path())
        .await
        .unwrap()
}

fn runtime_config(limits: download_kernel::network::Limits) -> download_kernel::runtime::Config {
    app::settings(
        limits,
        WindowConfig {
            requests: 16,
            task_requests: 8,
            bytes: 128 * 1024,
            disk_jobs: 8,
            disk_high: 65536,
            disk_low: 32768,
        },
        TIME,
    )
}
pub(crate) fn settings() -> BtConfig {
    BtConfig {
        connection: config(),
        tracker: Some(Client::new(tracker::settings()).unwrap()),
        dht: None,
        pex: None,
        utp: None,
        session_timeout: TIME,
    }
}
pub(crate) fn files(dir: &TempDir, length: u64) -> Vec<Entry> {
    vec![Entry::Selected {
        path: dir.path().join("out"),
        length,
        share: true,
    }]
}

#[tokio::test]
async fn offline_dispatch_rechecks_direction_when_a_seed_file_disappears() {
    let dir = tempfile::tempdir().unwrap();
    let config = runtime_config(common::limits()).controller;
    let (h, worker) = EngineHandle::open_trial(config, dir.path()).await.unwrap();
    let f = Fixture { dir, h, worker };
    let id = f.task(b"data", 4).await.id();
    f.commit_piece(
        id,
        0,
        b"data",
        download_kernel::storage::Evidence::BtSha1 {
            piece: Sha1::digest(b"data").into(),
        },
    )
    .await;
    f.h.complete(&f.h.download_ready(id).await.unwrap())
        .await
        .unwrap();
    let pause = f.h.submit(Command::Pause(Target::Task(id))).await.unwrap();
    pause.wait().await.unwrap();
    let dir = f.close().await;
    let out = dir.path().join("out");
    fs::remove_file(&out).unwrap();

    let app = open(&dir).await;
    let source = BtSource::Torrent {
        torrent: Torrent::parse(&single(b"data", 4)).unwrap(),
        entries: files(&dir, 4),
    };
    let mut task = app
        .restore_bt(id, source, Arc::new(settings()))
        .await
        .unwrap();
    wait(&mut task, BtState::Paused).await;
    let m = app.management();
    assert_eq!(m.snapshot(id).await.unwrap().task.recoverable, 4);
    assert!(!out.exists());
    app.set_online(false).await.unwrap();
    command(&app, Command::Sharing(id, false)).await;
    command(&app, Command::Resume(Target::Task(id))).await;
    wait(&mut task, BtState::Offline).await;
    assert_eq!(m.snapshot(id).await.unwrap().task.recoverable, 4);
    app.set_online(true).await.unwrap();
    wait(&mut task, BtState::Completed).await;
    assert_eq!(m.snapshot(id).await.unwrap().task.recoverable, 4);
    assert!(!out.exists());

    // 仅允许做种。准备后发现文件已丢失，必须重新判定下载额度，不能启动通告。
    command(
        &app,
        Command::SetLimit {
            scope: Scope::Task(id, Down),
            expected: None,
            limit: Limit::Blocked,
        },
    )
    .await;
    command(&app, Command::Sharing(id, true)).await;
    wait(&mut task, BtState::Blocked).await;
    let snapshot = m.snapshot(id).await.unwrap().task;
    assert_eq!((snapshot.recoverable, snapshot.shareable), (0, 0));
    assert!(m.connections(id).await.unwrap().is_empty());
    app.shutdown().await.unwrap();
}

fn source(dir: &TempDir, site: &TcpListener, private: bool) -> BtSource {
    BtSource::Torrent {
        torrent: tracker::torrent(&[endpoint(site)], private),
        entries: files(dir, 4),
    }
}
pub(crate) async fn wait(task: &mut BtTask, state: BtState) {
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
        assert_eq!(buf.as_slice(), advertised(hash, OUR));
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
pub(crate) async fn finished(site: &TcpListener) {
    let head = reply(site, &response(&[])).await;
    assert!(
        head.contains("event=completed")
            && head.contains("left=0&")
            && head.contains("trackerid=A%2B%26"),
        "{head}"
    );
}
pub(crate) async fn stopped(site: &TcpListener) {
    let head = reply(site, &response(&[])).await;
    assert!(head.contains("event=stopped"), "{head}");
}

#[tokio::test]
async fn tcp_download_does_not_require_a_free_udp_port() {
    let occupied = tokio::net::UdpSocket::bind("127.0.0.1:0").await.unwrap();
    let dir = tempfile::tempdir().unwrap();
    let app = open(&dir).await;
    let (site, remote) = (server().await, server().await);
    let cfg = BtConfig {
        utp: Some(Arc::new(download_kernel::runtime::BtUtp::after_tcp(
            occupied.local_addr().unwrap(),
            Arc::new(|a| a.ip().is_loopback()),
        ))),
        ..settings()
    };
    let mut task = app
        .add_bt(source(&dir, &site, true), Arc::new(cfg), false)
        .await
        .unwrap();
    announce(&site, &remote).await;
    let hash = tracker::torrent(&[endpoint(&site)], true).info_hash();
    let mut s = socket(&remote, hash).await;
    download(&mut s).await;
    finished(&site).await;
    wait(&mut task, BtState::Seeding).await;
    let (result, ()) = tokio::join!(app.shutdown(), stopped(&site));
    result.unwrap();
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
    let peer = app.management().connections(id).await.unwrap()[0].id;
    command(&app, Command::Resume(Target::Protocol(Protocol::Bt))).await;
    wait(&mut task, BtState::Downloading).await;
    assert_eq!(app.management().connections(id).await.unwrap()[0].id, peer);
    quiet(&remote).await;
    quiet(&site).await;
    app.set_online(false).await.unwrap();
    assert_eq!(timeout(TIME, s.read(&mut [0])).await.unwrap().unwrap(), 0);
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
async fn pasted_magnet_downloads_from_next_tracker_after_empty_announce() {
    let log = download_kernel::diagnostics::TransferLog::default();
    log.attach_worker();
    let dir = tempfile::tempdir().unwrap();
    let app = open(&dir).await;
    let (empty, site) = (server().await, server().await);
    let (mut stalled, mut peer) = (server().await, server().await);
    if stalled.local_addr().unwrap() > peer.local_addr().unwrap() {
        std::mem::swap(&mut stalled, &mut peer);
    }
    let raw = single(b"data", 4);
    let info = &raw[7..raw.len() - 1];
    let hash: [u8; 20] = Sha1::digest(info).into();
    let link = format!(
        r"magnet:?xt=urn:btih:{}&dn=33&tr=http\://{}/a&tr=udp\://example.org/announce&tr=http\://{}/b",
        hex::encode(hash),
        empty.local_addr().unwrap(),
        site.local_addr().unwrap()
    );
    let mut task = app
        .add_bt(
            BtSource::PublicMagnet {
                magnet: Magnet::parse(&link).unwrap(),
                directory: dir.path().into(),
            },
            Arc::new(settings()),
            false,
        )
        .await
        .unwrap();
    assert!(
        reply(&empty, &response(&[]))
            .await
            .contains("event=started")
    );
    let mut list = compact(stalled.local_addr().unwrap());
    list.extend(compact(peer.local_addr().unwrap()));
    assert!(reply(&site, &response(&list)).await.contains("left=1&"));
    // 排在前面的节点不回复握手，后面的节点仍能提供完整元数据。
    let (mut slow, _) = timeout(TIME, stalled.accept()).await.unwrap().unwrap();
    let mut hello = [0; 68];
    slow.read_exact(&mut hello).await.unwrap();
    let mut wire = timeout(
        Duration::from_secs(2),
        magnet::wire::handshake_on(&peer, hash),
    )
    .await
    .unwrap();
    send(&mut wire, &magnet::wire::greeting(7, info.len())).await;
    assert_eq!(read(&mut wire).await, b"\x14\x07d8:msg_typei0e5:piecei0ee");
    send(&mut wire, &magnet::wire::body(0, info.len(), info)).await;
    wait(&mut task, BtState::AwaitingLayout).await;
    assert_eq!(&*task.metainfo().unwrap(), raw);
    assert_eq!(
        timeout(TIME, slow.read(&mut hello)).await.unwrap().unwrap(),
        0
    );
    drop(stalled);
    task.bind_files(files(&dir, 4)).await.unwrap();
    download(&mut socket(&peer, hash).await).await;
    // 首轮后一次只通告一站。两站都必须收尾，监听端不能假设到达顺序。
    tokio::join!(finished(&site), finished(&empty));
    wait(&mut task, BtState::Seeding).await;
    assert_eq!(std::fs::read(dir.path().join("out")).unwrap(), b"data");
    let events = serde_json::to_value(log.drain()).unwrap();
    let rows = events.as_array().unwrap();
    for op in ["metadata", "layout", "peer_connected", "peer_verified"] {
        assert!(rows.iter().any(|e| e["op"] == op), "{op}: {events}");
    }
    let conn = rows.iter().find(|e| e["op"] == "peer_verified").unwrap()["detail"]
        .as_str()
        .unwrap()
        .split_whitespace()
        .find(|x| x.starts_with("conn="))
        .unwrap();
    for stage in [
        "Availability",
        "Interested",
        "Unchoke",
        "Claim",
        "Request",
        "Received",
    ] {
        let state = format!("state={stage}");
        let n = rows
            .iter()
            .filter(|e| {
                let fields = e["detail"].as_str().unwrap();
                e["op"] == "peer_step"
                    && fields.split_whitespace().any(|x| x == conn)
                    && fields.split_whitespace().any(|x| x == state)
            })
            .count();
        assert_eq!(n, 1, "{stage}: {events}");
    }
    for state in ["Empty", "Available"] {
        assert!(
            rows.iter()
                .any(|e| e["op"] == "tracker" && e["detail"].as_str().unwrap().contains(state))
        );
    }
    for private in ["127.0.0.1", "magnet:", &hex::encode(hash)] {
        assert!(!events.to_string().contains(private));
    }
    let (result, (), ()) = tokio::join!(app.shutdown(), stopped(&site), stopped(&empty));
    result.unwrap();
}

async fn pending_magnet(
    app: &Runtime,
    dir: &TempDir,
    site: &TcpListener,
    remote: &TcpListener,
    cfg: Arc<BtConfig>,
) -> (BtTask, String, [u8; 20]) {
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
            cfg,
            false,
        )
        .await
        .unwrap();
    assert!(announce(site, remote).await.contains("left=1&"));
    let mut s = magnet::wire::handshake_on(remote, hash).await;
    send(&mut s, &magnet::wire::greeting(7, info.len())).await;
    assert_eq!(read(&mut s).await, b"\x14\x07d8:msg_typei0e5:piecei0ee");
    send(&mut s, &magnet::wire::body(0, info.len(), info)).await;
    wait(&mut task, BtState::AwaitingLayout).await;
    let metadata = task.metainfo().unwrap();
    assert_eq!(&*metadata, raw);
    (task, uri, hash)
}

#[tokio::test]
async fn committed_magnet_leaves_awaiting_layout_when_driver_cannot_load_progress() {
    let dir = tempfile::tempdir().unwrap();
    open(&dir).await.shutdown().await.unwrap();
    // 仅在临时库登记文件时破坏该任务的进度，保留已提交的磁链绑定和发现快照。
    rusqlite::Connection::open(dir.path().join("application/db/tasks.sqlite3"))
        .unwrap()
        .execute_batch(
            "CREATE TRIGGER bad_progress AFTER INSERT ON task_files
             BEGIN UPDATE task_resume SET progress=X'00' WHERE task=NEW.task; END;",
        )
        .unwrap();
    let app = open(&dir).await;
    let (site, remote) = (server().await, server().await);
    let (mut task, uri, _) = pending_magnet(&app, &dir, &site, &remote, Arc::new(settings())).await;
    let archive = Torrent::parse(&task.metainfo().unwrap()).unwrap();
    let error = BtError::Kernel(Error::InvalidStore);
    assert_eq!(task.bind_files(files(&dir, 4)).await, Err(error));
    wait(
        &mut task,
        BtState::Failed(download_kernel::bt::discovery::Failure::Peer(error)),
    )
    .await;
    assert_eq!(app.failed_p2p_tasks().await.unwrap(), [task.id()].into());
    let magnet = Magnet::parse(&uri).unwrap();
    assert_eq!(
        app.bound_magnet_outputs(task.id(), &magnet, dir.path(), &archive)
            .await
            .unwrap(),
        [Some(dir.path().join("out"))]
    );
    quiet(&remote).await;
    app.shutdown().await.unwrap();
}

#[tokio::test]
async fn magnet_waits_for_authorization_keeps_tracker_and_restores_a_seed_without_completed() {
    let dir = tempfile::tempdir().unwrap();
    let app = open(&dir).await;
    let (site, remote) = (server().await, server().await);
    let cfg = Arc::new(settings());
    let (mut task, uri, hash) = pending_magnet(&app, &dir, &site, &remote, cfg.clone()).await;
    let magnet = || Magnet::parse(&uri).unwrap();
    let id = task.id();
    let metadata = task.metainfo().unwrap();
    let archive = Torrent::parse(&metadata).unwrap();
    assert!(matches!(
        app.bound_magnet_outputs(id, &magnet(), dir.path(), &archive)
            .await,
        Err(BtError::Kernel(Error::Conflict))
    ));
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
    // 模拟绑定后、宿主保存新记录前退出。只读找回映射不应授权来源或重新通告。
    assert!(matches!(
        app.bound_magnet_outputs(id, &wrong, dir.path(), &archive)
            .await,
        Err(BtError::Kernel(Error::Conflict))
    ));
    assert!(matches!(
        app.bound_magnet_outputs(id, &magnet(), &dir.path().join("other"), &archive)
            .await,
        Err(BtError::Kernel(Error::Conflict))
    ));
    let foreign = Torrent::parse(&single(b"else", 4)).unwrap();
    assert!(matches!(
        app.bound_magnet_outputs(id, &magnet(), dir.path(), &foreign)
            .await,
        Err(BtError::Identity)
    ));
    assert_eq!(
        app.bound_magnet_outputs(id, &magnet(), dir.path(), &archive)
            .await
            .unwrap(),
        [Some(dir.path().join("out"))]
    );
    assert_eq!(app.bt_state(id).await.unwrap(), BtState::AwaitingSource);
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

    // 恢复已绑定文件的磁链时会加载种子元数据，但 Tracker 仍来自原磁链。
    let saved = tracker_resume::snapshot(&dir, id);
    assert_eq!(saved["trackers"][0]["source"], "magnet");
    assert!(saved["trackers"][0]["tier"].is_null());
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
    let mut upload = publisher.session(&seed).unwrap();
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
        hex::encode(seed.torrent().identity().sha256().unwrap())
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
    assert_eq!(
        torrent.identity().sha256(),
        seed.torrent().identity().sha256()
    );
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

#[tokio::test]
async fn shared_listener_matches_only_public_authorized_swarm_and_releases_connections() {
    let dir = tempfile::tempdir().unwrap();
    let mut app = open(&dir).await;
    let (site, listener) = (server().await, server().await);
    let local = listener.local_addr().unwrap();
    let cfg = Arc::new(settings());
    app.listen_bt(
        listener,
        cfg.clone(),
        Arc::new(|addr| addr.ip().is_loopback()),
    )
    .unwrap();
    let mut task = app
        .add_bt(source(&dir, &site, false), cfg, false)
        .await
        .unwrap();
    assert!(reply(&site, &response(&[])).await.contains("event=started"));
    wait(&mut task, BtState::Downloading).await;
    let hash = tracker::torrent(&[endpoint(&site)], false).info_hash();
    let mut rejected = TcpStream::connect(local).await.unwrap();
    rejected
        .write_all(&handshake([33; 20], THEIR))
        .await
        .unwrap();
    assert!(timeout(TIME, rejected.read_u8()).await.unwrap().is_err());
    let mut stream = TcpStream::connect(local).await.unwrap();
    for part in handshake(hash, THEIR).chunks(7) {
        stream.write_all(part).await.unwrap();
    }
    let mut buf = [0; 68];
    timeout(TIME, stream.read_exact(&mut buf))
        .await
        .unwrap()
        .unwrap();
    assert_eq!(buf.as_slice(), handshake(hash, OUR));
    download(&mut stream).await;
    finished(&site).await;
    wait(&mut task, BtState::Seeding).await;
    send(&mut stream, &[2]).await;
    assert_eq!(read(&mut stream).await, [1]);
    send(&mut stream, &request(6, 0, 0, 4)).await;
    assert_eq!(read(&mut stream).await, piece(0, 0, b"data"));
    let (result, ()) = tokio::join!(app.shutdown(), stopped(&site));
    result.unwrap();
    let _bound = TcpListener::bind(local).await.unwrap();
}

#[tokio::test]
async fn shared_listener_refuses_private_torrent_even_with_matching_hash_and_config() {
    let dir = tempfile::tempdir().unwrap();
    let mut app = open(&dir).await;
    let (site, listener) = (server().await, server().await);
    let local = listener.local_addr().unwrap();
    let cfg = Arc::new(settings());
    app.listen_bt(listener, cfg.clone(), Arc::new(|a| a.ip().is_loopback()))
        .unwrap();
    let mut task = app
        .add_bt(source(&dir, &site, true), cfg, false)
        .await
        .unwrap();
    assert!(reply(&site, &response(&[])).await.contains("event=started"));
    wait(&mut task, BtState::Downloading).await;
    let hash = tracker::torrent(&[endpoint(&site)], true).info_hash();
    let mut stream = TcpStream::connect(local).await.unwrap();
    // 没有公开候选时，端口可以在读到握手之前就关闭。
    let _ = stream.write_all(&handshake(hash, THEIR)).await;
    assert!(timeout(TIME, stream.read_u8()).await.unwrap().is_err());
    let (result, ()) = tokio::join!(app.shutdown(), stopped(&site));
    result.unwrap();
}

#[tokio::test]
async fn metadata_tcp_peer_keeps_its_bitfield_and_unchoke_across_layout() {
    metadata_layout_case(&[5, 0x80], false, false).await;
}
#[tokio::test]
async fn pause_releases_metadata_connection_waiting_for_layout() {
    metadata_layout_case(&[4, 0, 0, 0, 0], true, false).await;
}
#[tokio::test]
async fn invalid_bitfield_padding_discards_only_the_metadata_socket() {
    metadata_layout_case(&[5, 0x81], false, false).await;
}
#[tokio::test]
async fn metadata_fast_handoff_preserves_have_all_and_grants_without_unchoke() {
    metadata_layout_case(&[14], false, false).await;
}
#[tokio::test]
async fn scoped_pex_waits_for_public_metadata_and_reuses_the_tcp_stream() {
    metadata_layout_case(&[5, 0x80], false, true).await;
}
async fn metadata_layout_case(availability: &[u8], pause: bool, exchange: bool) {
    let dir = tempfile::tempdir().unwrap();
    let mut cfg = settings();
    let app = if exchange {
        cfg.pex = Some(pex::settings());
        Runtime::open_task_scoped(runtime_config(common::limits()), dir.path())
            .await
            .unwrap()
    } else {
        open(&dir).await
    };
    let (site, peer) = (server().await, server().await);
    let raw = single(b"data", 4);
    let info = &raw[7..raw.len() - 1];
    let hash: [u8; 20] = Sha1::digest(info).into();
    let link = format!(
        "magnet:?xt=urn:btih:{}&tr={}",
        hex::encode(hash),
        endpoint(&site)
    );
    let mut task = app
        .add_bt(
            BtSource::PublicMagnet {
                magnet: Magnet::parse(&link).unwrap(),
                directory: dir.path().into(),
            },
            Arc::new(cfg),
            false,
        )
        .await
        .unwrap();
    reply(&site, &response(&compact(peer.local_addr().unwrap()))).await;
    let mut wire = if availability == [14] {
        let (mut wire, _) = timeout(TIME, peer.accept()).await.unwrap().unwrap();
        let mut hello = [0; 68];
        wire.read_exact(&mut hello).await.unwrap();
        assert_eq!(hello.as_slice(), advertised(hash, OUR));
        wire.write_all(&advertised(hash, THEIR)).await.unwrap();
        assert_eq!(read(&mut wire).await, [15]);
        assert_eq!(&read(&mut wire).await[..2], &[20, 0]);
        send(&mut wire, availability).await;
        send(&mut wire, &[17, 255, 255, 255, 255]).await;
        send(&mut wire, &[17, 0, 0, 0, 0]).await;
        wire
    } else {
        let mut wire = magnet::wire::handshake_on(&peer, hash).await;
        send(&mut wire, availability).await;
        send(&mut wire, &[1]).await;
        wire
    };
    if exchange {
        let greeting = format!(
            "\x14\x00d1:md11:ut_metadatai7e6:ut_pexi9ee13:metadata_sizei{}ee",
            info.len()
        );
        send(&mut wire, greeting.as_bytes()).await;
    } else {
        send(&mut wire, &magnet::wire::greeting(7, info.len())).await;
    }
    assert_eq!(read(&mut wire).await, b"\x14\x07d8:msg_typei0e5:piecei0ee");
    send(&mut wire, &magnet::wire::body(0, info.len(), info)).await;
    wait(&mut task, BtState::AwaitingLayout).await;
    if pause || availability == [5, 0x81] {
        if pause {
            command(&app, Command::Pause(Target::Task(task.id()))).await;
            wait(&mut task, BtState::Paused).await;
        }
        assert_eq!(
            timeout(TIME, wire.read_u8())
                .await
                .unwrap()
                .unwrap_err()
                .kind(),
            std::io::ErrorKind::UnexpectedEof
        );
        command(&app, Command::Remove(task.id())).await;
        app.shutdown().await.unwrap();
        return;
    }
    assert!(
        timeout(Duration::from_millis(60), wire.peek(&mut [0]))
            .await
            .is_err()
    );
    task.bind_files(files(&dir, 4)).await.unwrap();
    // 公开任务绑定后才在同一连接上声明 PEX。
    let greeting = read(&mut wire).await;
    assert_eq!(&greeting[..2], &[20, 0]);
    assert_eq!(greeting.windows(6).any(|key| key == b"ut_pex"), exchange);
    assert_eq!(read(&mut wire).await, [2]);
    assert_eq!(read(&mut wire).await, request(6, 0, 0, 4));
    send(&mut wire, &piece(0, 0, b"data")).await;
    assert_eq!(read(&mut wire).await, [4, 0, 0, 0, 0]);
    assert_eq!(read(&mut wire).await, [3]);
    finished(&site).await;
    wait(&mut task, BtState::Seeding).await;
    assert_eq!(std::fs::read(dir.path().join("out")).unwrap(), b"data");
    drop(wire);
    command(&app, Command::Remove(task.id())).await;
    app.shutdown().await.unwrap();
}

#[tokio::test]
async fn shared_metadata_two_peers_out_of_order() {
    shared_case(false).await;
}
#[tokio::test]
async fn shared_metadata_conflict_reuses_other_peer() {
    shared_case(true).await;
}
async fn shared_case(conflict: bool) {
    let dir = tempfile::tempdir().unwrap();
    let app = open(&dir).await;
    let (site, peer) = (server().await, server().await);
    let raw = single(&[7; 900], 1);
    let info = &raw[7..raw.len() - 1];
    let hash: [u8; 20] = Sha1::digest(info).into();
    let link = format!(
        "magnet:?xt=urn:btih:{}&tr={}",
        hex::encode(hash),
        endpoint(&site)
    );
    let mut task = app
        .add_bt(
            BtSource::PublicMagnet {
                magnet: Magnet::parse(&link).unwrap(),
                directory: dir.path().into(),
            },
            Arc::new({
                let mut c = settings();
                c.connection.expected_peer = None;
                c
            }),
            false,
        )
        .await
        .unwrap();

    let other = server().await;
    let mut addresses = compact(peer.local_addr().unwrap()).to_vec();
    addresses.extend(compact(other.local_addr().unwrap()));
    reply(&site, &response(&addresses)).await;
    let mut a = magnet::wire::handshake_on(&peer, hash).await;
    send(&mut a, b"\x14\x00d1:md11:ut_metadatai7eee").await;
    assert_eq!(read(&mut a).await, b"\x14\x07d8:msg_typei0e5:piecei0ee");
    let (mut b, _) = timeout(TIME, other.accept()).await.unwrap().unwrap();
    let mut hello = [0; 68];
    b.read_exact(&mut hello).await.unwrap();
    b.write_all(&extended(hash, [55; 20])).await.unwrap();
    assert_eq!(&read(&mut b).await[..2], &[20, 0]);
    send(&mut b, &magnet::wire::greeting(7, info.len())).await;
    assert_eq!(read(&mut b).await, b"\x14\x07d8:msg_typei0e5:piecei1ee");
    let mid = 16 * 1024;
    send(&mut b, &magnet::wire::body(1, info.len(), &info[mid..])).await;
    if conflict {
        send(&mut a, &magnet::wire::body(0, 2, b"xx")).await;
        assert_eq!(read(&mut b).await, b"\x14\x07d8:msg_typei0e5:piecei0ee");
        assert!(
            timeout(Duration::from_millis(40), a.peek(&mut [0]))
                .await
                .is_err()
        );
        send(&mut b, &magnet::wire::body(0, info.len(), &info[..mid])).await;
        assert_eq!(read(&mut b).await, b"\x14\x07d8:msg_typei0e5:piecei1ee");
        send(&mut b, &magnet::wire::body(1, info.len(), &info[mid..])).await;
    } else {
        send(&mut a, &magnet::wire::body(0, info.len(), &info[..mid])).await;
    }
    wait(&mut task, BtState::AwaitingLayout).await;
    command(&app, Command::Remove(task.id())).await;
    app.shutdown().await.unwrap();
}
