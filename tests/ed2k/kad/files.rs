//! 三个独立内核分别发布、索引、查源。真实 TCP 传输与 UDP 共享同一引擎预算。
use super::*;
#[path = "files/callback.rs"]
mod callback;
#[path = "files/packets.rs"]
pub(super) mod packets;
#[path = "files/tags.rs"]
mod tags;
use download_kernel::ed2k::kad::PeerPolicy;
use std::sync::atomic::{AtomicBool, Ordering};

const PUBLISHER: [u8; 16] = *b"a-publishing-kad";
const USER: [u8; 16] = *b"ed2k-publisher!!";
const READER: [u8; 16] = *b"ed2k-downloader!";

fn local() -> PeerPolicy {
    Arc::new(|a| a.ip().is_loopback())
}
fn client() -> Config {
    Config {
        user_hash: READER,
        expected_user: None,
        ..config()
    }
}
async fn publisher(f: &Fixture, server: SocketAddrV4) -> (Node, TcpListener, Config) {
    let listener = TcpListener::bind(listen()).await.unwrap();
    let port = listener.local_addr().unwrap().port().try_into().unwrap();
    let settings = Settings {
        tcp_port: port,
        ..config_for(PUBLISHER, vec![server])
    };
    let node = Node::bind(&f.h, listen(), settings).await.unwrap();
    let c = Config {
        port,
        user_hash: USER,
        expected_user: Some(READER),
        ..config()
    };
    (node, listener, c)
}

// 在声明的监听端口完成一次真实入站握手。只提供回环网段的可达性证据。
async fn observe(task: &Task, listener: &TcpListener, c: Config) {
    let mut remote = TcpStream::connect(listener.local_addr().unwrap())
        .await
        .unwrap();
    let (stream, _) = listener.accept().await.unwrap();
    let t = task.clone();
    let job = tokio::spawn(async move { t.accept(stream, c, deadline()).await });
    remote
        .write_all(&hello_extended(false, 0, READER))
        .await
        .unwrap();
    let (p, op, bytes) = read(&mut remote).await;
    assert_eq!((p, op), (BASE, 0x4c));
    assert_eq!(bytes[..16], c.user_hash);
    drop(remote);
    let _ = timeout(common::TIME, job).await.unwrap().unwrap();
}

#[tokio::test(flavor = "multi_thread", worker_threads = 3)]
async fn publishes_indexes_finds_and_transfers_with_no_server() {
    transfer(download_kernel::ed2k::PeerCrypt::Supported).await;
}
#[tokio::test]
async fn mandatory_tcp_obfuscation_survives_kad_publication_and_indexing() {
    transfer(download_kernel::ed2k::PeerCrypt::Required).await;
}
async fn transfer(crypt: download_kernel::ed2k::PeerCrypt) {
    let index = Fixture::new().await;
    let a = Fixture::new().await;
    let b = Fixture::new().await;
    let root = Node::bind(&index.h, listen(), config_for(SEED, vec![]))
        .await
        .unwrap();
    let service = root.serve_sources(local()).unwrap();
    assert!(matches!(
        root.serve_sources(local()),
        Err(Ed2kError::Kernel(Error::Busy))
    ));
    let (source, listener, c) = publisher(&a, root.local_addr()).await;
    let reader = bind(&b, vec![root.local_addr()]).await;
    let data = b"Kad2 source from a verified part";
    let src = seed(&a, data).await;
    let dst = b.small(data).await;
    let send = source
        .track_with_crypt(&src, USER, local(), crypt)
        .await
        .unwrap();
    let enabled = Arc::new(AtomicBool::new(true));
    let allow = enabled.clone();
    let receive = reader
        .track(
            &dst,
            READER,
            Arc::new(move |a| a.ip().is_loopback() && allow.load(Ordering::Acquire)),
        )
        .await
        .unwrap();
    assert!(matches!(
        send.publish(deadline()).await,
        Err(Ed2kError::Capability)
    ));
    assert!(matches!(
        send.search(deadline()).await,
        Err(Ed2kError::Network(NetworkError::Policy))
    ));
    assert!(matches!(
        receive.publish(deadline()).await,
        Err(Ed2kError::Network(NetworkError::Policy))
    ));
    assert_eq!(service.sources(), 0);
    observe(&src, &listener, c).await;
    let c = Config { crypt, ..c };
    let report = send.publish(deadline()).await.unwrap();
    assert_eq!((report.requests, report.responses), (1, 1));
    assert_eq!(service.sources(), 1);
    assert!(
        matches!(send.publish(deadline()).await,Err(Ed2kError::Network(NetworkError::RetryAt(at))) if at==report.next)
    );
    let found = receive.search(deadline()).await.unwrap();
    assert_eq!(
        (found.requests, found.responses, found.peers.len()),
        (1, 1, 1)
    );
    let peer = &found.peers[0];
    assert_eq!(
        SocketAddr::V4(peer.address()),
        listener.local_addr().unwrap()
    );
    assert_eq!(peer.user_hash(), USER);
    assert!(dst.sources().is_empty());
    let mut candidates = dst
        .candidates(client(), None, Some((&receive, &found)))
        .unwrap();
    assert_eq!(candidates.len(), 1);
    let candidate = candidates.pop().unwrap();
    assert_eq!(candidate.origins(), [download_kernel::ed2k::Origin::Kad]);
    assert_eq!(candidate.address(), peer.address());
    assert_eq!(
        receive
            .connect(
                peer,
                Config {
                    expected_user: Some([9; 16]),
                    ..client()
                },
                deadline()
            )
            .await,
        Err(Ed2kError::Kernel(Error::Conflict))
    );
    enabled.store(false, Ordering::Release);
    assert!(candidate.origins().is_empty());
    assert_eq!(
        receive.connect(peer, client(), deadline()).await,
        Err(Ed2kError::Network(NetworkError::Policy))
    );
    enabled.store(true, Ordering::Release);
    let (download, upload) = tokio::join!(receive.connect(peer, client(), deadline()), async {
        let (s, _) = timeout(common::TIME, listener.accept())
            .await
            .unwrap()
            .unwrap();
        src.accept(s, c, deadline()).await
    });
    download.unwrap();
    upload.unwrap();
    assert_eq!(b.bytes(), data);
    assert_eq!(
        a.h.snapshot(src.id()).await.unwrap().task.uploaded,
        data.len() as u128
    );
    assert_eq!(
        receive.connect(peer, client(), deadline()).await,
        Err(Ed2kError::Network(NetworkError::Policy))
    );
    command(&a, Command::Sharing(src.id(), false)).await;
    assert!(matches!(
        send.publish(deadline()).await,
        Err(Ed2kError::Network(NetworkError::Policy))
    ));
    // 已经写入远端的索引只能等待对方过期，停止分享立即影响本机。
    assert_eq!(service.sources(), 1);
    for f in [&index, &a, &b] {
        let usage = f.h.network().usage();
        assert!(!usage.ed2k_server);
        assert_eq!(usage.kad_queries, 0);
    }
    drop(service);
    source.shutdown().await;
    reader.shutdown().await;
    root.shutdown().await;
    a.close().await;
    b.close().await;
    index.close().await;
}

#[tokio::test]
async fn paused_waiter_wakes_for_resume_and_delete_drains_the_query() {
    let f = Fixture::new().await;
    let other = Fixture::new().await;
    let udp = UdpSocket::bind(listen()).await.unwrap();
    let node = bind(&f, vec![address(&udp)]).await;
    let task = f.small(b"pending").await;
    let foreign = other.small(b"pending").await;
    assert!(matches!(
        node.track(&foreign, READER, local()).await,
        Err(Ed2kError::Kernel(Error::Conflict))
    ));
    command(&f, Command::Pause(Target::Task(task.id()))).await;
    let track = Arc::new(node.track(&task, READER, local()).await.unwrap());
    assert!(matches!(
        node.track(&task, READER, local()).await,
        Err(Ed2kError::Network(NetworkError::Control(Error::Conflict)))
    ));
    let copy = track.clone();
    let waiting = tokio::spawn(async move { copy.next(deadline()).await });
    assert!(
        timeout(Duration::from_millis(30), udp.recv_from(&mut [0; 45]))
            .await
            .is_err()
    );
    assert_eq!(f.h.network().usage().kad_queries, 0);
    command(&f, Command::Resume(Target::Task(task.id()))).await;
    f.h.management().prepare_task(task.id()).await.unwrap();
    assert_eq!(recv(&udp, &node).await, [0xe4, 1]);
    command(&f, Command::Sharing(task.id(), false)).await;
    assert_eq!(f.h.network().usage().kad_queries, 1);
    command(&f, Command::Remove(task.id())).await;
    assert_eq!(f.h.network().usage().kad_queries, 0);
    assert!(matches!(waiting.await.unwrap(), Err(Ed2kError::Cancelled)));
    assert!(matches!(
        track.next(deadline()).await,
        Err(Ed2kError::Network(NetworkError::Stale))
    ));
    assert!(f.h.network().usage().kad_bound);
    node.shutdown().await;
    f.close().await;
    other.close().await;
}

#[tokio::test]
async fn stop_sharing_removes_queued_publication_before_receipt_without_spending_tokens() {
    let f = Fixture::new().await;
    let udp = UdpSocket::bind(listen()).await.unwrap();
    let (node, listener, c) = publisher(&f, address(&udp)).await;
    let task = seed(&f, b"burst").await;
    let t = node.track(&task, USER, local()).await.unwrap();
    observe(&task, &listener, c).await;
    let bw = f.h.bandwidth();
    tokio::time::sleep(Duration::from_millis(2)).await;
    bw.set_control(
        Upload,
        download_kernel::ControlBudget {
            bytes_per_second: 1.try_into().unwrap(),
            burst_bytes: 128.try_into().unwrap(),
            max_message: 128.try_into().unwrap(),
            messages_per_second: 1.try_into().unwrap(),
            burst_messages: 1.try_into().unwrap(),
            max_waiters: 4.try_into().unwrap(),
        },
    )
    .unwrap();
    bw.control_message(
        Upload,
        128,
        &tokio_util::sync::CancellationToken::new(),
        || Ok(()),
    )
    .await
    .unwrap();
    let before = bw.control_usage(Upload).bytes.transferred;
    let job = tokio::spawn(async move { t.next(deadline()).await });
    timeout(common::TIME, async {
        while bw.control_usage(Upload).waiting == 0 {
            tokio::task::yield_now().await;
        }
    })
    .await
    .unwrap();
    assert_eq!(f.h.network().usage().kad_queries, 0);
    command(&f, Command::Sharing(task.id(), false)).await;
    assert_eq!(bw.control_usage(Upload).waiting, 0);
    assert_eq!(bw.control_usage(Upload).bytes.transferred, before);
    assert!(matches!(job.await.unwrap(), Err(Ed2kError::Cancelled)));
    assert!(udp.try_recv_from(&mut [0; 64]).is_err());
    node.shutdown().await;
    f.close().await;
}

#[tokio::test]
async fn three_times_upload_revokes_inflight_publication_without_closing_kad() {
    let f = Fixture::new().await;
    let udp = UdpSocket::bind(listen()).await.unwrap();
    let (node, listener, c) = publisher(&f, address(&udp)).await;
    let task = seed(&f, b"data").await;
    let key = digest(b"data");
    command(
        &f,
        Command::Policy(
            task.id(),
            download_kernel::SharePolicy::Ratio(3.try_into().unwrap()),
        ),
    )
    .await;
    let t = Arc::new(node.track(&task, USER, local()).await.unwrap());
    observe(&task, &listener, c).await;
    let copy = t.clone();
    let job = tokio::spawn(async move { copy.publish(deadline()).await });
    assert_eq!(recv(&udp, &node).await, [0xe4, 1]);
    let mut peer = TcpStream::connect(listener.local_addr().unwrap())
        .await
        .unwrap();
    let (s, _) = listener.accept().await.unwrap();
    let task2 = task.clone();
    let transfer = tokio::spawn(async move { task2.accept(s, c, deadline()).await });
    peer.write_all(&hello_extended(false, 0, READER))
        .await
        .unwrap();
    assert_eq!(read(&mut peer).await.1, 0x4c);
    peer.write_all(&packet(BASE, 0x54, &key)).await.unwrap();
    assert_eq!(read(&mut peer).await.1, 0x60);
    assert_eq!(read(&mut peer).await.1, 0x55);
    for _ in 0..3 {
        peer.write_all(&packet(BASE, 0x47, &ranges(key, 0, 4)))
            .await
            .unwrap();
        let (p, op, data) = read(&mut peer).await;
        assert_eq!(packet(p, op, &data), response(key, 0, b"data"));
    }
    timeout(common::TIME, transfer)
        .await
        .unwrap()
        .unwrap()
        .unwrap();
    assert!(matches!(job.await.unwrap(), Err(Ed2kError::Cancelled)));
    assert_eq!(
        f.h.snapshot(task.id()).await.unwrap().task.share,
        Share::TargetReached
    );
    assert!(matches!(
        t.publish(deadline()).await,
        Err(Ed2kError::Network(NetworkError::Policy))
    ));
    assert!(f.h.network().usage().kad_bound);
    node.shutdown().await;
    f.close().await;
}

#[tokio::test]
async fn runtime_discovers_from_kad_without_direct_targets_or_server() {
    use crate::runtime as app;
    use download_kernel::runtime::{Ed2kConfig, Ed2kKad, Ed2kState};
    let index = Fixture::new().await;
    let owner = Fixture::new().await;
    let root = Node::bind(&index.h, listen(), config_for(SEED, vec![]))
        .await
        .unwrap();
    let service = root.serve_sources(local()).unwrap();
    let (source, listener, c) = publisher(&owner, root.local_addr()).await;
    let data = b"runtime Kad2";
    let src = seed(&owner, data).await;
    let send = source.track(&src, USER, local()).await.unwrap();
    observe(&src, &listener, c).await;
    send.publish(deadline()).await.unwrap();
    assert_eq!(service.sources(), 1);

    let dir = tempfile::tempdir().unwrap();
    let rt = app::open(&dir).await;
    let cfg = Ed2kConfig {
        connection: client(),
        kad: Some(Arc::new(Ed2kKad {
            local: listen(),
            settings: config_for(LOCAL, vec![root.local_addr()]),
        })),
        ..app::settings()
    };
    let out = dir.path().join("out");
    let mut task = rt
        .add_ed2k(app::link(data), out.clone(), Arc::new(cfg), false)
        .await
        .unwrap();
    let (s, _) = timeout(common::TIME, listener.accept())
        .await
        .unwrap()
        .unwrap();
    src.accept(s, c, deadline()).await.unwrap();
    app::wait(&mut task, Ed2kState::Sharing).await;
    assert_eq!(fs::read(out).unwrap(), data);
    rt.shutdown().await.unwrap();
    drop(send);
    source.shutdown().await;
    root.shutdown().await;
    owner.close().await;
    index.close().await;
}

#[tokio::test]
async fn runtime_busy_kad_port_does_not_block_an_approved_direct_source() {
    use crate::runtime as app;
    use download_kernel::runtime::{Ed2kConfig, Ed2kKad, Ed2kState};
    let dir = tempfile::tempdir().unwrap();
    let rt = app::open(&dir).await;
    let occupied = UdpSocket::bind(listen()).await.unwrap();
    let site = TcpListener::bind(listen()).await.unwrap();
    let cfg = Ed2kConfig {
        direct: vec![app::addr(&site)],
        kad: Some(Arc::new(Ed2kKad {
            local: address(&occupied),
            settings: config_for(LOCAL, vec![]),
        })),
        ..app::settings()
    };
    let mut task = rt
        .add_ed2k(
            app::link(b"direct"),
            dir.path().join("out"),
            Arc::new(cfg),
            false,
        )
        .await
        .unwrap();
    app::serve(&site, b"direct").await;
    app::wait(&mut task, Ed2kState::Sharing).await;
    assert_eq!(
        task.last_error(),
        Some(Ed2kError::Io(io::ErrorKind::AddrInUse))
    );
    rt.shutdown().await.unwrap();
}
