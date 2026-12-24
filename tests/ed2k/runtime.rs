//! 只用应用入口和真实回环套接字推进 ED2K。测试对端自行生成线格式。
use super::*;
#[path = "../common/runtime.rs"]
mod app;
#[path = "runtime/lifecycle.rs"]
mod lifecycle;
use app::command;
use download_kernel::{
    Limit, Protocol, SharePolicy,
    runtime::{Ed2kConfig, Ed2kState as State, Ed2kTask, Runtime},
};
use std::{
    net::{SocketAddr, SocketAddrV4},
    sync::Arc,
};

pub(super) fn runtime_config() -> download_kernel::runtime::Config {
    let mut network = common::limits();
    network.inbound = 5;
    network.callback_reserve = 1;
    network.task_streams = 8;
    app::settings(
        network,
        WindowConfig {
            requests: 16,
            task_requests: 8,
            bytes: 2 * 1024 * 1024,
            disk_jobs: 8,
            disk_high: 1024 * 1024,
            disk_low: 512 * 1024,
        },
        TIME,
    )
}

pub(super) async fn open(dir: &TempDir) -> Runtime {
    Runtime::open_trial(runtime_config(), dir.path())
        .await
        .unwrap()
}

pub(super) fn settings() -> Ed2kConfig {
    Ed2kConfig {
        connection: config(),
        allow: Arc::new(|a| a.ip().is_loopback()),
        direct: vec![],
        server: None,
        kad: None,
        exchange: false,
        udp_reask: false,
        incoming: None,
        session_timeout: TIME,
    }
}

pub(super) fn link(data: &[u8]) -> Link {
    Link::parse(&url(data.len() as u64, digest(data))).unwrap()
}

#[tokio::test]
async fn offline_dispatch_checks_missing_ed2k_output_only_after_upload_is_unblocked() {
    let dir = tempfile::tempdir().unwrap();
    let (h, worker) = EngineHandle::open_trial(runtime_config().controller, dir.path())
        .await
        .unwrap();
    let f = Fixture { dir, h, worker };
    let id = integrity::commit_file(&f, b"data").await;
    let dir = f.close().await;
    let out = dir.path().join("out");
    fs::remove_file(&out).unwrap();

    let app = open(&dir).await;
    let scope = Scope::Task(id, Upload);
    command(
        &app,
        Command::SetLimit {
            scope,
            expected: None,
            limit: Limit::Blocked,
        },
    )
    .await;
    // 无地址、Server 或 Kad。仅让真实驱动调度，运行中不需要任何测试对端。
    let mut task = app
        .restore_ed2k(id, link(b"data"), out.clone(), Arc::new(settings()))
        .await
        .unwrap();
    wait(&mut task, State::Blocked).await;
    let m = app.management();
    assert_eq!(m.snapshot(id).await.unwrap().task.recoverable, 4);
    assert!(!out.exists());
    let revision = m.limit(scope).await.unwrap().saved.unwrap().revision;
    command(
        &app,
        Command::SetLimit {
            scope,
            expected: Some(revision),
            limit: Limit::Unlimited,
        },
    )
    .await;
    wait(&mut task, State::Downloading).await;
    let snapshot = m.snapshot(id).await.unwrap().task;
    assert_eq!((snapshot.recoverable, snapshot.shareable), (0, 0));
    assert!(m.connections(id).await.unwrap().is_empty());
    app.shutdown().await.unwrap();
}

pub(super) async fn wait(task: &mut Ed2kTask, state: State) {
    let r = timeout(
        common::TIME,
        task.wait_for(|s| *s == state || matches!(s, State::Failed(_))),
    )
    .await;
    assert!(
        matches!(r,Ok(Ok(s)) if s==state),
        "expected {state:?}, got {:?}, {:?}",
        task.state(),
        task.last_error()
    );
}
async fn site() -> TcpListener {
    TcpListener::bind("127.0.0.1:0").await.unwrap()
}
pub(super) fn addr(peer: &TcpListener) -> SocketAddrV4 {
    let SocketAddr::V4(a) = peer.local_addr().unwrap() else {
        unreachable!()
    };
    a
}
async fn quiet(site: &TcpListener) {
    assert!(
        timeout(Duration::from_millis(60), site.accept())
            .await
            .is_err()
    );
}
pub(super) async fn send(s: &mut TcpStream, data: &[u8]) {
    let root = digest(data);
    identify(s, root).await;
    assert_eq!(read(s).await, (BASE, 0x54, root.to_vec()));
    s.write_all(&packet(BASE, 0x55, &[])).await.unwrap();
    assert_eq!(
        read(s).await,
        (BASE, 0x47, ranges(root, 0, data.len() as u32))
    );
    s.write_all(&response(root, 0, data)).await.unwrap();
}
pub(super) async fn serve(site: &TcpListener, data: &[u8]) {
    let (mut s, _) = timeout(common::TIME, site.accept()).await.unwrap().unwrap();
    assert_eq!(read(&mut s).await.1, 1);
    s.write_all(&hello(true)).await.unwrap();
    send(&mut s, data).await;
}

#[tokio::test]
async fn ed2k_identity_matches_full_link_and_retains_numbered_output_after_restart() {
    let dir = tempfile::tempdir().unwrap();
    let root = dir.path().canonicalize().unwrap();
    let output = root.join("out.tar.gz");
    fs::write(&output, b"user").unwrap();
    let raw = url(4, digest(b"data"));
    let other = format!("{raw}|sources,127.0.0.1:1|/");
    let cfg = Arc::new(settings());
    let app = open(&dir).await;
    let add = |source: &str| {
        app.add_ed2k(
            Link::parse(source).unwrap(),
            output.clone(),
            cfg.clone(),
            true,
        )
    };
    let first = add(&raw).await.unwrap().id();
    let second = add(&other).await.unwrap().id();
    assert_ne!(first, second);
    assert_eq!(second, add(&other).await.unwrap().id());
    let actual = root.join("out.tar（2）.gz");
    let m = app.management();
    assert_eq!(
        m.ed2k_output(first).await.unwrap(),
        root.join("out.tar（1）.gz")
    );
    assert_eq!(m.ed2k_output(second).await.unwrap(), actual);
    assert_eq!(
        m.find_ed2k(&Link::parse(&other).unwrap(), output.clone())
            .await
            .unwrap(),
        Some(second)
    );
    assert_eq!(fs::read(&output).unwrap(), b"user");
    app.shutdown().await.unwrap();
    fs::rename(&output, root.join("moved")).unwrap();
    let app = open(&dir).await;
    for (source, wrong) in [(&raw, actual.clone()), (&other, root.join("foreign"))] {
        assert!(matches!(
            app.restore_ed2k(second, Link::parse(source).unwrap(), wrong, cfg.clone())
                .await,
            Err(Ed2kError::Kernel(Error::Conflict))
        ));
    }
    for path in [actual.clone(), output.clone()] {
        let t = app
            .restore_ed2k(second, Link::parse(&other).unwrap(), path, cfg.clone())
            .await
            .unwrap();
        assert_eq!(t.id(), second);
    }
    assert_eq!(app.management().ed2k_output(second).await.unwrap(), actual);
    assert!(!output.exists());
    assert_eq!(app.management().task_ids().await.unwrap().len(), 2);
    app.shutdown().await.unwrap();
}

#[tokio::test]
async fn ed2k_identity_content_hash_alone_cannot_authorize_explicit_restore() {
    use download_kernel::{
        TaskKey,
        controller::Outcome,
        storage::{Entry, Layout},
    };
    let dir = tempfile::tempdir().unwrap();
    let output = dir.path().canonicalize().unwrap().join("out");
    let app = open(&dir).await;
    let old = Command::AddLayout {
        key: TaskKey {
            protocol: Protocol::Ed2k,
            fingerprint: format!("ed2k:4:{}", hex::encode(digest(b"data"))),
            destination: output.to_str().unwrap().into(),
        },
        layout: Layout::Files(vec![Entry::Selected {
            path: output.clone(),
            length: 4,
            share: true,
        }]),
        paused: true,
    };
    let Outcome::Added(id) = app
        .management()
        .submit(old)
        .await
        .unwrap()
        .wait()
        .await
        .unwrap()
    else {
        panic!()
    };
    app.shutdown().await.unwrap();

    let app = open(&dir).await;
    let cfg = Arc::new(settings());
    assert_eq!(
        app.management()
            .find_ed2k(&link(b"data"), output.clone())
            .await
            .unwrap(),
        None
    );
    assert!(matches!(
        app.restore_ed2k(id, link(b"oops"), output.clone(), cfg.clone())
            .await,
        Err(Ed2kError::Kernel(Error::Conflict))
    ));
    assert!(matches!(
        app.restore_ed2k(id, link(b"data"), output.clone(), cfg.clone())
            .await,
        Err(Ed2kError::Kernel(Error::Conflict))
    ));
    let new = app
        .add_ed2k(link(b"data"), output.clone(), cfg, true)
        .await
        .unwrap();
    assert_ne!(new.id(), id);
    assert_eq!(app.management().ed2k_output(id).await.unwrap(), output);
    assert_eq!(
        app.management().ed2k_output(new.id()).await.unwrap(),
        output.with_file_name("out（1）")
    );
    app.shutdown().await.unwrap();
}

#[tokio::test]
async fn paused_duplicate_restarts_without_authority_and_only_restores_original_layout() {
    let dir = tempfile::tempdir().unwrap();
    let peer = site().await;
    let out = dir.path().join("out");
    let cfg = Arc::new(Ed2kConfig {
        direct: vec![addr(&peer)],
        ..settings()
    });
    let app = open(&dir).await;
    let mut task = app
        .add_ed2k(link(b"data"), out.clone(), cfg.clone(), true)
        .await
        .unwrap();
    let id = task.id();
    wait(&mut task, State::Paused).await;
    assert_eq!(
        app.add_ed2k(link(b"data"), out.clone(), cfg.clone(), false)
            .await
            .unwrap()
            .id(),
        id
    );
    assert!(matches!(
        app.add_ed2k(link(b"data"), out.clone(), Arc::new(settings()), false)
            .await,
        Err(Ed2kError::Kernel(Error::Conflict))
    ));
    quiet(&peer).await;
    app.shutdown().await.unwrap();
    assert_eq!(task.state(), State::Closed);

    let app = open(&dir).await;
    assert_eq!(app.ed2k_state(id).await.unwrap(), State::AwaitingSource);
    let other = dir.path().join("other");
    for (src, path) in [(link(b"oops"), out.clone()), (link(b"data"), other.clone())] {
        assert!(matches!(
            app.restore_ed2k(id, src, path, cfg.clone()).await,
            Err(Ed2kError::Kernel(Error::Conflict))
        ));
    }
    assert!(!other.exists());
    let mut t = app
        .restore_ed2k(id, link(b"data"), out.clone(), cfg.clone())
        .await
        .unwrap();
    wait(&mut t, State::Paused).await;
    let scope = Scope::Protocol(Protocol::Ed2k, Down);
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
    wait(&mut t, State::Blocked).await;
    quiet(&peer).await;
    let rev = app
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
            expected: Some(rev),
            limit: Limit::Unlimited,
        },
    )
    .await;
    let mut events = app.task_events();
    serve(&peer, b"data").await;
    // 写入完成后还需进入分享状态，订阅者不能只收到下载字节变化。
    timeout(TIME, async {
        loop {
            events.changed().await.unwrap();
            if app.ed2k_state(id).await.unwrap() == State::Sharing {
                break;
            }
        }
    })
    .await
    .unwrap();
    wait(&mut t, State::Sharing).await;
    assert_eq!(fs::read(&out).unwrap(), b"data");
    command(&app, Command::Remove(id)).await;
    wait(&mut t, State::Removed).await;
    assert!(matches!(
        app.restore_ed2k(id, link(b"data"), out, cfg).await,
        Err(Ed2kError::Kernel(Error::Missing))
    ));
    assert!(app.management().task_ids().await.unwrap().is_empty());
    app.shutdown().await.unwrap();
}

#[tokio::test]
async fn failed_p2p_ed2k_write_restores_same_task_after_permission_is_repaired() {
    let dir = tempfile::tempdir().unwrap();
    let peer = site().await;
    let out = dir.path().join("out");
    let cfg = Arc::new(Ed2kConfig {
        direct: vec![addr(&peer)],
        ..settings()
    });
    let app = open(&dir).await;
    let mut task = app
        .add_ed2k(link(b"data"), out.clone(), cfg.clone(), true)
        .await
        .unwrap();
    let id = task.id();
    wait(&mut task, State::Paused).await;
    let original = fs::metadata(&out).unwrap().permissions();
    let mut read_only = original.clone();
    read_only.set_readonly(true);
    fs::set_permissions(&out, read_only).unwrap();
    // 特权用户可能绕过文件权限，无法模拟写入失败。
    if fs::OpenOptions::new()
        .read(true)
        .write(true)
        .open(&out)
        .is_ok()
    {
        fs::set_permissions(&out, original).unwrap();
        app.shutdown().await.unwrap();
        eprintln!("SKIP: 当前进程仍能写入只读文件，无法模拟 ED2K 写入失败");
        return;
    }
    command(&app, Command::Resume(Target::Task(id))).await;
    serve(&peer, b"data").await;
    let failed = State::Failed(Ed2kError::Kernel(Error::Storage));
    wait(&mut task, failed).await;
    fs::set_permissions(&out, original).unwrap();
    assert_eq!(
        app.management().snapshot(id).await.unwrap().task.verified,
        0
    );
    assert!(matches!(
        app.restore_ed2k(id, link(b"oops"), out.clone(), cfg.clone())
            .await,
        Err(Ed2kError::Kernel(Error::Conflict))
    ));
    assert_eq!(app.ed2k_state(id).await.unwrap(), failed);
    assert_eq!(app.failed_p2p_tasks().await.unwrap(), [id].into());
    quiet(&peer).await;
    let mut recovered = app
        .restore_ed2k(id, link(b"data"), out.clone(), cfg)
        .await
        .unwrap();
    assert_eq!(recovered.id(), id);
    assert!(app.failed_p2p_tasks().await.unwrap().is_empty());
    command(&app, Command::Resume(Target::Task(id))).await;
    serve(&peer, b"data").await;
    wait(&mut recovered, State::Sharing).await;
    assert_eq!(fs::read(&out).unwrap(), b"data");
    assert_eq!(app.management().task_ids().await.unwrap(), vec![id]);
    app.shutdown().await.unwrap();
}

#[tokio::test]
async fn never_dials_link_hints_or_denied_addresses_and_rejects_invalid_config_before_creation() {
    let dir = tempfile::tempdir().unwrap();
    let app = open(&dir).await;
    let peer = site().await;
    let denied = site().await;
    let out = dir.path().join("out");
    let cfg = Ed2kConfig {
        session_timeout: Duration::ZERO,
        ..settings()
    };
    assert!(matches!(
        app.add_ed2k(link(b"a"), out.clone(), Arc::new(cfg), false)
            .await,
        Err(Ed2kError::Kernel(Error::InvalidInput))
    ));
    assert!(!out.exists());
    let hint = addr(&peer);
    let raw = format!("{}|sources,{hint}|/", url(1, digest(b"a")));
    let cfg = Ed2kConfig {
        direct: vec![addr(&denied)],
        allow: Arc::new(move |a| a == hint),
        ..settings()
    };
    let mut t = app
        .add_ed2k(Link::parse(&raw).unwrap(), out, Arc::new(cfg), false)
        .await
        .unwrap();
    wait(&mut t, State::Downloading).await;
    quiet(&peer).await;
    quiet(&denied).await;
    app.shutdown().await.unwrap();
}

#[tokio::test]
async fn verified_download_serves_inbound_then_stops_exactly_at_ratio() {
    let dir = tempfile::tempdir().unwrap();
    let app = open(&dir).await;
    let peer = site().await;
    let cfg = Arc::new(Ed2kConfig {
        direct: vec![addr(&peer), addr(&peer)],
        ..settings()
    });
    let mut task = app
        .add_ed2k(link(b"data"), dir.path().join("out"), cfg, false)
        .await
        .unwrap();
    serve(&peer, b"data").await;
    wait(&mut task, State::Sharing).await;
    quiet(&peer).await;
    let id = task.id();
    assert_eq!(
        app.management().snapshot(id).await.unwrap().task.policy,
        SharePolicy::Unlimited
    );
    command(
        &app,
        Command::Policy(id, SharePolicy::Ratio(3.try_into().unwrap())),
    )
    .await;
    let mut s = TcpStream::connect(addr(&peer)).await.unwrap();
    let (stream, _) = peer.accept().await.unwrap();
    let t = task.clone();
    let upload = tokio::spawn(async move { t.accept(stream).await });
    s.write_all(&hello(false)).await.unwrap();
    assert_eq!(read(&mut s).await.1, 0x4c);
    let root = digest(b"data");
    s.write_all(&packet(BASE, 0x54, &root)).await.unwrap();
    assert_eq!(read(&mut s).await.1, 0x60);
    assert_eq!(read(&mut s).await.1, 0x55);
    for _ in 0..3 {
        s.write_all(&packet(BASE, 0x47, &ranges(root, 0, 4)))
            .await
            .unwrap();
        let (tag, op, body) = read(&mut s).await;
        assert_eq!(packet(tag, op, &body), response(root, 0, b"data"));
    }
    timeout(common::TIME, upload)
        .await
        .unwrap()
        .unwrap()
        .unwrap();
    wait(&mut task, State::Completed).await;
    let state = app.management().snapshot(id).await.unwrap().task;
    assert_eq!((state.share, state.uploaded), (Share::TargetReached, 12));
    app.shutdown().await.unwrap();
}

#[tokio::test]
async fn live_handshake_is_revoked_for_pause_network_change_and_removal() {
    let dir = tempfile::tempdir().unwrap();
    let app = open(&dir).await;
    let peer = site().await;
    let cfg = Arc::new(Ed2kConfig {
        direct: vec![addr(&peer)],
        ..settings()
    });
    let mut task = app
        .add_ed2k(link(b"data"), dir.path().join("out"), cfg, false)
        .await
        .unwrap();
    for step in 0..3 {
        let (mut s, _) = timeout(common::TIME, peer.accept()).await.unwrap().unwrap();
        assert_eq!(read(&mut s).await.1, 1);
        match step {
            0 => {
                let target = Target::Protocol(Protocol::Ed2k);
                command(&app, Command::Pause(target)).await;
                wait(&mut task, State::Paused).await;
                quiet(&peer).await;
                command(&app, Command::Resume(target)).await;
            }
            1 => {
                app.network_changed().unwrap();
            }
            _ => {
                command(&app, Command::Remove(task.id())).await;
                wait(&mut task, State::Removed).await;
            }
        }
        assert_eq!(
            timeout(common::TIME, s.read(&mut [0]))
                .await
                .unwrap()
                .unwrap(),
            0
        );
    }
    quiet(&peer).await;
    app.shutdown().await.unwrap();
}

#[tokio::test]
async fn empty_file_completes_without_starting_any_source() {
    let dir = tempfile::tempdir().unwrap();
    let app = open(&dir).await;
    let peer = site().await;
    let cfg = Arc::new(Ed2kConfig {
        direct: vec![addr(&peer)],
        ..settings()
    });
    let mut task = app
        .add_ed2k(link(b""), dir.path().join("out"), cfg, false)
        .await
        .unwrap();
    wait(&mut task, State::Completed).await;
    quiet(&peer).await;
    app.shutdown().await.unwrap();
}

#[tokio::test]
async fn shared_listener_dispatches_first_request_to_verified_file_and_releases_on_pause() {
    let dir = tempfile::tempdir().unwrap();
    let mut app = open(&dir).await;
    let (seed, listener) = (site().await, site().await);
    let local = addr(&listener);
    let mut cfg = settings();
    cfg.connection.port = local.port().try_into().unwrap();
    cfg.direct = vec![addr(&seed)];
    let cfg = Arc::new(cfg);
    app.listen_ed2k(listener, cfg.clone()).await.unwrap();
    let mut tasks = Vec::new();
    for (name, data) in [("a", b"xxxx"), ("b", b"data")] {
        let mut task = app
            .add_ed2k(link(data), dir.path().join(name), cfg.clone(), false)
            .await
            .unwrap();
        serve(&seed, data).await;
        wait(&mut task, State::Sharing).await;
        tasks.push(task);
    }
    let mut peer = TcpStream::connect(local).await.unwrap();
    let hash = digest(b"data");
    peer.write_all(&hello(false)).await.unwrap();
    assert_eq!(read(&mut peer).await.1, 0x4c);
    peer.write_all(&packet(BASE, 0x54, &hash)).await.unwrap();
    assert_eq!(read(&mut peer).await.1, 0x60);
    assert_eq!(read(&mut peer).await.1, 0x55);
    peer.write_all(&packet(BASE, 0x47, &ranges(hash, 0, 4)))
        .await
        .unwrap();
    let (tag, op, bytes) = read(&mut peer).await;
    assert_eq!(packet(tag, op, &bytes), response(hash, 0, b"data"));
    command(&app, Command::Pause(Target::Task(tasks[1].id()))).await;
    wait(&mut tasks[1], State::Paused).await;
    assert_eq!(
        app.management()
            .snapshot(tasks[0].id())
            .await
            .unwrap()
            .task
            .uploaded,
        0
    );
    assert_eq!(
        app.management()
            .snapshot(tasks[1].id())
            .await
            .unwrap()
            .task
            .uploaded,
        4
    );
    assert!(
        timeout(common::TIME, peer.read_u8())
            .await
            .unwrap()
            .is_err()
    );
    app.shutdown().await.unwrap();
    let _bound = TcpListener::bind(local).await.unwrap();
}
