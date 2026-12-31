//! 内核、网络和文件均走真实路径，只在连接到达已知协议阶段后推进时钟。
use super::*;

async fn advance(seconds: u64) {
    tokio::time::pause();
    tokio::time::advance(Duration::from_secs(seconds)).await;
    tokio::time::resume();
}

async fn incoming(task: &Ed2kTask) -> (TcpStream, Job) {
    let listener = site().await;
    let mut client = TcpStream::connect(addr(&listener)).await.unwrap();
    let (stream, _) = listener.accept().await.unwrap();
    let task = task.clone();
    let job = tokio::spawn(async move { task.accept(stream).await });
    client.write_all(&hello(false)).await.unwrap();
    assert_eq!(read(&mut client).await.1, 0x4c);
    (client, job)
}

async fn drained(app: &Runtime, task: &Ed2kTask) {
    assert!(task.peers().is_empty() && task.queue_positions().is_empty());
    let state = app.management().session().await.unwrap();
    let net = state.network;
    assert_eq!(
        (
            net.occupied,
            net.streams,
            net.dialing,
            net.draining,
            net.inbound
        ),
        (0, 0, 0, 0, 0)
    );
    assert_eq!((state.active.downloads, state.active.uploads), (0, 0));
    assert_eq!(state.windows, Default::default());
    for control in [state.control_download, state.control_upload] {
        assert_eq!(
            (control.waiting, control.messages.held, control.bytes.held),
            (0, 0, 0)
        );
    }
    let usage = app.management().limit(Scope::Combined).await.unwrap();
    assert_eq!((usage.usage.held, usage.waiting), (0, 0));
}

#[tokio::test]
async fn ignored_or_denied_frames_cannot_keep_an_idle_upload_socket_alive() {
    let dir = tempfile::tempdir().unwrap();
    let app = open(&dir).await;
    let seed = site().await;
    let mut cfg = settings();
    cfg.direct.push(addr(&seed));
    cfg.connection.idle_timeout = Duration::from_secs(10);
    let mut task = app
        .add_ed2k(link(b"data"), dir.path().join("out"), Arc::new(cfg), false)
        .await
        .unwrap();
    serve(&seed, b"data").await;
    wait(&mut task, State::Sharing).await;
    let ((mut idle, stalled), (mut active, serving)) =
        tokio::join!(incoming(&task), incoming(&task));
    advance(6).await;
    // 未协商的来源交换和其他文件的查询不能延长当前文件上传连接的寿命。
    let mut ignored = packet(EXT, 0x81, &digest(b"data"));
    let other = digest(b"other");
    ignored.extend(packet(BASE, 0x4f, &other));
    idle.write_all(&ignored).await.unwrap();
    assert_eq!(read(&mut idle).await, (BASE, 0x48, other.to_vec()));
    let query = packet(BASE, 0x4f, &digest(b"data"));
    active.write_all(&query).await.unwrap();
    assert_eq!(read(&mut active).await.1, 0x50);
    advance(6).await;
    assert_eq!(
        timeout(Duration::from_secs(1), stalled)
            .await
            .unwrap()
            .unwrap(),
        Err(Ed2kError::Timeout)
    );
    closed(&mut idle).await;
    assert_eq!(task.peers().len(), 1);
    active.write_all(&query).await.unwrap();
    assert_eq!(read(&mut active).await.1, 0x50);
    active.write_all(&packet(BASE, 0x56, &[])).await.unwrap();
    timeout(common::TIME, serving)
        .await
        .unwrap()
        .unwrap()
        .unwrap();
    drained(&app, &task).await;
    app.shutdown().await.unwrap();
}

/// 三个独立对端各自复用监听端口，模拟同一任务跨多轮重连。
async fn join_queue(listener: &TcpListener, hash: Hash) -> TcpStream {
    let (mut socket, _) = timeout(common::TIME, listener.accept())
        .await
        .unwrap()
        .unwrap();
    socket.set_nodelay(true).unwrap();
    assert_eq!(read(&mut socket).await.1, 1);
    socket.write_all(&hello(true)).await.unwrap();
    identify(&mut socket, hash).await;
    assert_eq!(read(&mut socket).await, (BASE, 0x54, hash.to_vec()));
    socket
}

async fn closed(socket: &mut TcpStream) {
    assert_eq!(
        timeout(common::TIME, socket.read(&mut [0]))
            .await
            .unwrap()
            .unwrap(),
        0
    );
}

#[tokio::test]
async fn concurrent_peer_churn_hands_off_stalled_parts_and_drains_on_pause() {
    let dir = tempfile::tempdir().unwrap();
    let app = open(&dir).await;
    let sites = [site().await, site().await, site().await];
    let mut cfg = settings();
    cfg.direct = sites.iter().map(addr).collect();
    cfg.connection.idle_timeout = Duration::from_secs(10);
    cfg.session_timeout = Duration::from_secs(3600);
    let data = b"data";
    let hash = digest(data);
    let mut task = app
        .add_ed2k(link(data), dir.path().join("out"), Arc::new(cfg), true)
        .await
        .unwrap();
    let target = Target::Task(task.id());
    let admit = packet(BASE, 0x55, &[]);
    let request = (BASE, 0x47, ranges(hash, 0, 4));
    let frame = response(hash, 0, data);
    wait(&mut task, State::Paused).await;
    for round in 1..=churn::rounds() {
        command(&app, Command::Resume(target)).await;
        wait(&mut task, State::Downloading).await;
        let (mut stalled, mut backup, mut queued) = tokio::join!(
            join_queue(&sites[0], hash),
            join_queue(&sites[1], hash),
            join_queue(&sites[2], hash),
        );
        // 第一条连接只给出半块。第二条获准传输后等待同一片，第三条仍在对端排队。
        stalled.write_all(&admit).await.unwrap();
        assert_eq!(read(&mut stalled).await, request);
        stalled.write_all(&frame[..frame.len() - 2]).await.unwrap();
        backup.write_all(&admit).await.unwrap();
        queued
            .write_all(&packet(BASE, 0x5c, &7u32.to_le_bytes()))
            .await
            .unwrap();
        timeout(common::TIME, async {
            loop {
                let received = app
                    .management()
                    .limit(Scope::Direction(Down))
                    .await
                    .unwrap();
                let queue = task.queue_positions();
                if received.usage.transferred == 2 * round as u128
                    && queue.len() == 1
                    && queue[0].rank == Some(7)
                {
                    break;
                }
                tokio::task::yield_now().await;
            }
        })
        .await
        .unwrap();
        let state = app.management().session().await.unwrap();
        assert_eq!((state.network.connected, state.network.occupied), (3, 3));
        assert_eq!((state.windows.requests, state.active.downloads), (1, 1));
        assert_eq!(task.peers().len(), 3);
        assert!(
            matches!(backup.try_read(&mut [0]), Err(e) if e.kind() == io::ErrorKind::WouldBlock)
        );
        advance(12).await;
        closed(&mut stalled).await;
        assert_eq!(read(&mut backup).await, request);
        // 备用连接已接管正文窗口，此时暂停必须一并撤销在途请求和远端排位。
        command(&app, Command::Pause(target)).await;
        wait(&mut task, State::Paused).await;
        tokio::join!(closed(&mut backup), closed(&mut queued));
        drained(&app, &task).await;
        let view = app.management().snapshot(task.id()).await.unwrap().task;
        assert_eq!((view.verified, view.recoverable, view.shareable), (0, 0, 0));
        // 出站候选保留到本轮授权过期。推进一小时，确认旧地址和排队冷却可释放。
        advance(3600).await;
        assert_eq!(app.management().session().await.unwrap().network.sources, 0);
    }
    command(&app, Command::Resume(target)).await;
    serve(&sites[0], data).await;
    wait(&mut task, State::Sharing).await;
    assert_eq!(fs::read(dir.path().join("out")).unwrap(), data);
    app.shutdown().await.unwrap();
}

#[tokio::test]
async fn task_scoped_two_peers_share_a_part_and_the_last_block_commits_it() {
    let dir = tempfile::tempdir().unwrap();
    let mut runtime = runtime_config();
    runtime.controller.windows.bytes = 384 * 1024;
    let app = Runtime::open_task_scoped(runtime, dir.path())
        .await
        .unwrap();
    let sites = [site().await, site().await];
    let mut cfg = settings();
    cfg.direct = sites.iter().map(addr).collect();
    const N: usize = 64 * 1024;
    let data = [vec![1; N], vec![2; N]].concat();
    let hash = digest(&data);
    let file = dir.path().join("out");
    let mut task = app
        .add_ed2k(link(&data), file.clone(), Arc::new(cfg), false)
        .await
        .unwrap();
    let (mut a, mut b) = tokio::join!(join_queue(&sites[0], hash), join_queue(&sites[1], hash));
    let admit = packet(BASE, 0x55, &[]);
    a.write_all(&admit).await.unwrap();
    assert_eq!(read(&mut a).await.2, ranges(hash, 0, N as u32));
    b.write_all(&admit).await.unwrap();
    assert_eq!(read(&mut b).await.2, ranges(hash, N as u32, 2 * N as u32));
    assert_eq!(
        app.management().session().await.unwrap().windows.requests,
        2
    );
    b.write_all(&response(hash, N as u32, &data[N..]))
        .await
        .unwrap();
    timeout(TIME, async {
        while app
            .management()
            .snapshot(task.id())
            .await
            .unwrap()
            .task
            .written
            != N as u64
        {
            tokio::task::yield_now().await;
        }
    })
    .await
    .unwrap();
    assert_eq!(
        app.management()
            .snapshot(task.id())
            .await
            .unwrap()
            .task
            .shareable,
        0
    );
    a.write_all(&response(hash, 0, &data[..N])).await.unwrap();
    wait(&mut task, State::Sharing).await;
    assert_eq!(fs::read(file).unwrap(), data);
    app.shutdown().await.unwrap();
}

#[tokio::test]
async fn scheduled_peer_advances_past_the_original_deadline_with_valid_data() {
    let dir = tempfile::tempdir().unwrap();
    let app = Runtime::open_task_scoped(runtime_config(), dir.path())
        .await
        .unwrap();
    let listener = site().await;
    let mut cfg = settings();
    cfg.direct = vec![addr(&listener)];
    cfg.session_timeout = Duration::from_secs(3);
    cfg.connection.idle_timeout = Duration::from_secs(5);
    let data = b"abcd";
    let hash = digest(data);
    let file = dir.path().join("out");
    let mut task = app
        .add_ed2k(link(data), file.clone(), Arc::new(cfg), false)
        .await
        .unwrap();
    let mut a = join_queue(&listener, hash).await;
    a.write_all(&packet(BASE, 0x55, &[])).await.unwrap();
    assert_eq!(read(&mut a).await.2, ranges(hash, 0, 4));
    for (i, c) in data.iter().enumerate() {
        advance(1).await;
        a.write_all(&response(hash, i as u32, &[*c])).await.unwrap();
        timeout(Duration::from_secs(2), async {
            while app.task_transferred(task.id(), Down) < (i + 1) as u128 {
                tokio::task::yield_now().await;
            }
        })
        .await
        .unwrap_or_else(|_| {
            panic!(
                "frame {i} bytes={} state={:?} error={:?} peers={:?}",
                app.task_transferred(task.id(), Down),
                task.state(),
                task.last_error(),
                task.peers()
            )
        });
    }
    wait(&mut task, State::Sharing).await;
    assert_eq!(fs::read(file).unwrap(), data);
    app.shutdown().await.unwrap();
}
