use super::*;
use crate::runtime as app;
use download_kernel::runtime::{Ed2kCallback, Ed2kConfig, Ed2kServer, Ed2kState};

fn enabled(server: &TcpListener) -> Ed2kConfig {
    Ed2kConfig {
        server: Some(Arc::new(Ed2kServer {
            settings: settings(server),
            policy: Default::default(),
        })),
        ..app::settings()
    }
}

async fn assign(s: &mut TcpStream) {
    s.write_all(&packet(BASE, 0x40, &[127, 0, 0, 1]))
        .await
        .unwrap();
}

#[tokio::test]
async fn runtime_shares_login_rejects_conflicting_service_and_reauthorizes_on_network_change() {
    let dir = tempfile::tempdir().unwrap();
    let rt = app::open(&dir).await;
    let (server, peer) = (listen().await, listen().await);
    let cfg = Arc::new(enabled(&server));
    let data = b"from server";
    let hash = digest(data);
    let mut a = rt
        .add_ed2k(app::link(data), dir.path().join("a"), cfg.clone(), false)
        .await
        .unwrap();
    let mut s = login(&server).await;
    assign(&mut s).await;
    query(&mut s, hash, data.len() as u32).await;
    let other = dir.path().join("b");
    assert!(matches!(
        rt.add_ed2k(
            app::link(b"other"),
            other.clone(),
            Arc::new(enabled(&server)),
            false
        )
        .await,
        Err(Ed2kError::Kernel(Error::Conflict))
    ));
    assert!(!other.exists());
    s.write_all(&found(hash, &[])).await.unwrap();
    let mut b = rt
        .add_ed2k(app::link(b"other"), other, cfg, false)
        .await
        .unwrap();
    query(&mut s, digest(b"other"), 5).await;
    assert!(
        timeout(Duration::from_millis(60), server.accept())
            .await
            .is_err()
    );
    rt.set_online(false).await.unwrap();
    app::wait(&mut a, Ed2kState::Offline).await;
    app::wait(&mut b, Ed2kState::Offline).await;
    eof(&mut s).await;
    rt.management()
        .submit(Command::Pause(Target::Task(b.id())))
        .await
        .unwrap()
        .wait()
        .await
        .unwrap();
    rt.set_online(true).await.unwrap();
    let mut s = login(&server).await;
    assign(&mut s).await;
    query(&mut s, hash, data.len() as u32).await;
    s.write_all(&found(hash, &[([127, 0, 0, 1], address(&peer).port())]))
        .await
        .unwrap();
    app::serve(&peer, data).await;
    app::wait(&mut a, Ed2kState::Sharing).await;
    let (tag, op, bytes) = read(&mut s).await;
    assert_eq!((tag, op), (BASE, 0x15));
    assert_eq!(&bytes[4..20], &hash);
    app::wait(&mut b, Ed2kState::Paused).await;
    rt.shutdown().await.unwrap();
    eof(&mut s).await;
}

#[tokio::test]
async fn runtime_bad_low_id_callback_does_not_suppress_next_authorized_path() {
    let dir = tempfile::tempdir().unwrap();
    let rt = app::open(&dir).await;
    let server = listen().await;
    let listener = Arc::new(listen().await);
    let mut cfg = enabled(&server);
    cfg.connection.port = address(&listener).port().try_into().unwrap();
    Arc::get_mut(cfg.server.as_mut().unwrap())
        .unwrap()
        .settings
        .port = cfg.connection.port;
    let incoming = listener.clone();
    cfg.incoming = Some(Arc::new(move |target| {
        assert!(matches!(target, Ed2kCallback::Server(_)));
        let incoming = incoming.clone();
        Box::pin(async move { incoming.accept().await.map(|(s, _)| s) })
    }));
    let data = b"callback";
    let hash = digest(data);
    let mut task = rt
        .add_ed2k(
            app::link(data),
            dir.path().join("out"),
            Arc::new(cfg),
            false,
        )
        .await
        .unwrap();
    let mut s = login_at(&server, address(&listener).port()).await;
    assign(&mut s).await;
    query(&mut s, hash, data.len() as u32).await;
    let first = 0x00345678u32;
    let second = first + 1;
    s.write_all(&found(
        hash,
        &[(first.to_le_bytes(), 4662), (second.to_le_bytes(), 4662)],
    ))
    .await
    .unwrap();
    assert_eq!(
        read(&mut s).await,
        (BASE, 0x1c, first.to_le_bytes().to_vec())
    );
    let mut bad = TcpStream::connect(address(&listener)).await.unwrap();
    bad.write_all(&callback::low_hello(&server, first + 2))
        .await
        .unwrap();
    eof(&mut bad).await;
    assert_eq!(
        read(&mut s).await,
        (BASE, 0x1c, second.to_le_bytes().to_vec())
    );
    let mut good = TcpStream::connect(address(&listener)).await.unwrap();
    good.write_all(&callback::low_hello(&server, second))
        .await
        .unwrap();
    assert_eq!(read(&mut good).await.1, 0x4c);
    app::send(&mut good, data).await;
    app::wait(&mut task, Ed2kState::Sharing).await;
    assert_eq!(task.last_error(), Some(Ed2kError::Handshake));
    rt.shutdown().await.unwrap();
}

#[tokio::test]
async fn runtime_restarts_completed_file_and_only_responds_to_explicitly_awaited_upload() {
    use download_kernel::network::Path;
    let dir = tempfile::tempdir().unwrap();
    let rt = app::open(&dir).await;
    let (server, peer) = (listen().await, listen().await);
    let data = b"restored callback";
    let out = dir.path().join("out");
    let cfg = Ed2kConfig {
        direct: vec![address(&peer)],
        ..app::settings()
    };
    let mut task = rt
        .add_ed2k(app::link(data), out.clone(), Arc::new(cfg), false)
        .await
        .unwrap();
    app::serve(&peer, data).await;
    app::wait(&mut task, Ed2kState::Sharing).await;
    let id = task.id();
    rt.shutdown().await.unwrap();

    let rt = app::open(&dir).await;
    let mut task = rt
        .restore_ed2k(id, app::link(data), out, Arc::new(enabled(&server)))
        .await
        .unwrap();
    let mut s = login(&server).await;
    s.write_all(&packet(BASE, 0x40, &42u32.to_le_bytes()))
        .await
        .unwrap();
    assert_eq!(read(&mut s).await.1, 0x15);
    app::wait(&mut task, Ed2kState::Sharing).await;
    assert!(matches!(task.server_state(),Some(State::Online(session)) if session.low_id()));
    let invite = async {
        s.write_all(&callback::invitation(&peer, Some([2; 16])))
            .await
            .unwrap();
        let (mut conn, _) = timeout(common::TIME, peer.accept()).await.unwrap().unwrap();
        assert_eq!(read(&mut conn).await.1, 1);
        conn.write_all(&hello(true)).await.unwrap();
        let hash = digest(data);
        conn.write_all(&packet(BASE, 0x54, &hash)).await.unwrap();
        assert_eq!(read(&mut conn).await.1, 0x60);
        assert_eq!(read(&mut conn).await.1, 0x55);
        conn.write_all(&packet(BASE, 0x47, &ranges(hash, 0, data.len() as u32)))
            .await
            .unwrap();
        let (tag, op, body) = read(&mut conn).await;
        assert_eq!(packet(tag, op, &body), response(hash, 0, data));
        conn.write_all(&packet(BASE, 0x56, &[])).await.unwrap();
    };
    let (result, ()) = tokio::join!(biased;task.serve_callback(Path::ServerCallback),invite);
    result.unwrap();
    assert_eq!(
        rt.management().snapshot(id).await.unwrap().task.uploaded,
        data.len() as u128
    );
    rt.shutdown().await.unwrap();
}

#[tokio::test]
async fn shared_listener_routes_low_id_without_consuming_unrelated_hello() {
    let dir = tempfile::tempdir().unwrap();
    let mut rt = app::open(&dir).await;
    let server = listen().await;
    let listener = listen().await;
    let local = address(&listener);
    let mut cfg = enabled(&server);
    cfg.connection.port = local.port().try_into().unwrap();
    Arc::get_mut(cfg.server.as_mut().unwrap())
        .unwrap()
        .settings
        .port = cfg.connection.port;
    let cfg = Arc::new(cfg);
    rt.listen_ed2k(listener, cfg.clone()).await.unwrap();
    let data = b"callback";
    let hash = digest(data);
    let mut task = rt
        .add_ed2k(app::link(data), dir.path().join("out"), cfg, false)
        .await
        .unwrap();
    let mut s = login_at(&server, local.port()).await;
    assign(&mut s).await;
    query(&mut s, hash, data.len() as u32).await;
    let id = 0x00345678u32;
    s.write_all(&found(hash, &[(id.to_le_bytes(), 4662)]))
        .await
        .unwrap();
    assert_eq!(read(&mut s).await, (BASE, 0x1c, id.to_le_bytes().to_vec()));
    // 5 个入站名额中有 1 个仅供在途回调。普通连接不能挤掉它，也不能占用它来分享。
    let mut others = Vec::new();
    for i in 1..=4 {
        let mut other = TcpStream::connect(local).await.unwrap();
        other
            .write_all(&callback::low_hello(&server, id + i))
            .await
            .unwrap();
        assert_eq!(read(&mut other).await.1, 0x4c);
        others.push(other);
    }
    let mut wrong = TcpStream::connect(local).await.unwrap();
    let _ = wrong.write_all(&callback::low_hello(&server, id + 5)).await;
    rejected(&mut wrong).await;
    let mut good = TcpStream::connect(local).await.unwrap();
    good.write_all(&callback::low_hello(&server, id))
        .await
        .unwrap();
    assert_eq!(read(&mut good).await.1, 0x4c);
    app::send(&mut good, data).await;
    app::wait(&mut task, Ed2kState::Sharing).await;
    rt.shutdown().await.unwrap();
    for mut other in others {
        eof(&mut other).await;
    }
    let _bound = TcpListener::bind(local).await.unwrap();
}

#[tokio::test]
async fn ten_tasks_share_one_login_and_the_next_waits_for_a_slot() {
    let dir = tempfile::tempdir().unwrap();
    let mut options = app::runtime_config();
    options.controller.slots.downloads = 12;
    let rt = download_kernel::runtime::Runtime::open_trial(options, dir.path())
        .await
        .unwrap();
    let server = listen().await;
    let cfg = Arc::new(enabled(&server));
    let mut socket = None;
    let mut tasks = Vec::new();
    for i in 0..10u8 {
        let data = [i];
        tasks.push(
            rt.add_ed2k(
                app::link(&data),
                dir.path().join(i.to_string()),
                cfg.clone(),
                false,
            )
            .await
            .unwrap(),
        );
        if i == 0 {
            let mut s = login(&server).await;
            assign(&mut s).await;
            socket = Some(s);
        }
        app::wait(&mut tasks[i as usize], Ed2kState::Downloading).await;
        // 同一连接前五次允许连续查源，之后每二十秒恢复一次额度。
        if i >= 5 {
            elapse(21).await;
        }
        query(socket.as_mut().unwrap(), digest(&data), 1).await;
    }
    let mut next = rt
        .add_ed2k(app::link(b"next"), dir.path().join("next"), cfg, false)
        .await
        .unwrap();
    assert!(
        timeout(Duration::from_millis(100), server.accept())
            .await
            .is_err()
    );
    assert_eq!(next.state(), Ed2kState::Queued);
    rt.management()
        .submit(Command::Pause(Target::Task(tasks[0].id())))
        .await
        .unwrap()
        .wait()
        .await
        .unwrap();
    app::wait(&mut next, Ed2kState::Downloading).await;
    let mut s = socket.unwrap();
    elapse(21).await;
    query(&mut s, digest(b"next"), 4).await;
    rt.shutdown().await.unwrap();
    eof(&mut s).await;
}

#[tokio::test]
async fn removing_last_task_does_not_close_the_runtime_login() {
    let dir = tempfile::tempdir().unwrap();
    let rt = app::open(&dir).await;
    let server = listen().await;
    let cfg = Arc::new(enabled(&server));
    let mut first = rt
        .add_ed2k(
            app::link(b"first"),
            dir.path().join("first"),
            cfg.clone(),
            false,
        )
        .await
        .unwrap();
    let mut s = login(&server).await;
    assign(&mut s).await;
    query(&mut s, digest(b"first"), 5).await;
    rt.management()
        .submit(Command::Remove(first.id()))
        .await
        .unwrap()
        .wait()
        .await
        .unwrap();
    app::wait(&mut first, Ed2kState::Removed).await;
    drop(first);
    quiet(&mut s).await;
    rt.add_ed2k(app::link(b"second"), dir.path().join("second"), cfg, false)
        .await
        .unwrap();
    query(&mut s, digest(b"second"), 6).await;
    rt.shutdown().await.unwrap();
    eof(&mut s).await;
}
