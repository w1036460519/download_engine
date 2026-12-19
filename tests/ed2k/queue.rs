//! 真实 TCP 排队，只有等待协议重询间隔时推进虚拟时间。
use super::*;
use download_kernel::{
    Protocol,
    ed2k::{PeerPolicy, QueueReply},
    network::NetworkError,
};
use std::sync::Arc;
use tokio::net::UdpSocket;
use tokio::time::{advance, pause, resume};

async fn advance_by(seconds: u64) {
    pause();
    advance(Duration::from_secs(seconds)).await;
    resume();
}

async fn queued(task: &Task, hash: Hash) -> (TcpStream, Job) {
    queued_with(task, hash, None).await
}
async fn queued_with(task: &Task, hash: Hash, udp: Option<(u16, u8)>) -> (TcpStream, Job) {
    let l = TcpListener::bind("127.0.0.1:0").await.unwrap();
    let addr = l.local_addr().unwrap();
    let t = task.clone();
    let job = tokio::spawn(async move {
        t.connect(addr, config(), Instant::now() + Duration::from_secs(3600))
            .await
    });
    let (mut s, _) = timeout(TIME, l.accept()).await.unwrap().unwrap();
    handshake(&mut s, hash, udp).await;
    rank(task, &mut s, 42).await;
    (s, job)
}

async fn rank(t: &Task, s: &mut TcpStream, n: u32) {
    s.write_all(&packet(BASE, 0x5c, &n.to_le_bytes()))
        .await
        .unwrap();
    timeout(TIME, async {
        while !t.queue_positions().iter().any(|p| p.rank == Some(n)) {
            tokio::task::yield_now().await;
        }
    })
    .await
    .unwrap();
}

#[tokio::test]
async fn ranking_does_not_postpone_reask_and_queue_never_holds_a_download_window() {
    let f = Fixture::new().await;
    let t = f.small(b"abc").await;
    let hash = digest(b"abc");
    let (mut s, job) = queued(&t, hash).await;
    let before = t.queue_positions()[0];
    advance_by(890).await;
    rank(&t, &mut s, 9).await;
    assert_eq!(t.queue_positions()[0].retry_at, before.retry_at);
    assert!(s.try_read(&mut [0; 1]).is_err());
    assert_eq!(f.h.active().await.unwrap().downloads, 0);
    assert_eq!(f.h.window_usage().requests, 0);
    advance_by(11).await;
    assert_eq!(read(&mut s).await, (BASE, 0x54, hash.to_vec()));
    rank(&t, &mut s, 1).await;
    assert!(t.queue_positions()[0].retry_at > before.retry_at);
    s.write_all(&packet(BASE, 0x55, &[])).await.unwrap();
    assert_eq!(read(&mut s).await.1, 0x47);
    assert!(t.queue_positions().is_empty());
    s.write_all(&response(hash, 0, b"abc")).await.unwrap();
    assert_eq!(read(&mut s).await.1, 0x56);
    job.await.unwrap().unwrap();
    f.close().await;
}

#[tokio::test]
async fn disconnected_queue_keeps_cooldown_and_never_reuses_a_revoked_rank() {
    let f = Fixture::new().await;
    let t = f.small(b"abc").await;
    let (s, job) = queued(&t, digest(b"abc")).await;
    drop(s);
    assert_eq!(
        job.await.unwrap(),
        Err(Ed2kError::Io(io::ErrorKind::UnexpectedEof))
    );
    assert!(t.peers().is_empty());
    let old = t.queue_positions()[0];
    assert_eq!(old.user_hash, [2; 16]);
    assert_eq!(
        t.connect(old.address, config(), Instant::now() + TIME)
            .await
            .unwrap_err(),
        Ed2kError::Network(NetworkError::RetryAt(old.retry_at))
    );
    assert_eq!(f.h.network().usage().recent_dials, 1);
    f.h.submit(Command::Pause(Target::Task(t.id())))
        .await
        .unwrap()
        .wait()
        .await
        .unwrap();
    assert!(t.queue_positions().is_empty());
    f.h.submit(Command::Resume(Target::Task(t.id())))
        .await
        .unwrap()
        .wait()
        .await
        .unwrap();
    assert!(t.queue_positions().is_empty());
    f.close().await;
}

#[tokio::test]
async fn repeated_upload_requests_refresh_one_position_without_rejoining_the_queue() {
    let f = Fixture::new().await;
    let t = seed(&f, b"abc").await;
    let lease = f.h.upload_ready(t.id(), 0..3).await.unwrap();
    let l = TcpListener::bind("127.0.0.1:0").await.unwrap();
    let mut s = TcpStream::connect(l.local_addr().unwrap()).await.unwrap();
    let stream = l.accept().await.unwrap().0;
    let task = t.clone();
    let job = tokio::spawn(async move {
        task.accept(stream, config(), Instant::now() + Duration::from_secs(3600))
            .await
    });
    s.write_all(&hello(false)).await.unwrap();
    assert_eq!(read(&mut s).await.1, 0x4c);
    let start = packet(BASE, 0x54, &digest(b"abc"));
    s.write_all(&start).await.unwrap();
    let first = read(&mut s).await;
    assert_eq!((first.0, first.1, first.2[0]), (EXT, 0x60, 1));
    advance_by(901).await;
    s.write_all(&[start.clone(), start].concat()).await.unwrap();
    assert_eq!(read(&mut s).await, first);
    assert_eq!(f.h.active().await.unwrap().uploads, 1);
    drop(lease);
    assert_eq!(read(&mut s).await, (BASE, 0x55, vec![]));
    s.write_all(&packet(BASE, 0x56, &[])).await.unwrap();
    job.await.unwrap().unwrap();
    f.close().await;
}

fn allowed() -> PeerPolicy {
    Arc::new(|a| a.ip().is_loopback())
}

#[tokio::test]
async fn udp_checks_endpoint_version_and_cooldown_before_updating_rank() {
    let f = Fixture::new().await;
    let t = f.small(b"abc").await;
    let hash = digest(b"abc");
    let udp = UdpSocket::bind("127.0.0.1:0").await.unwrap();
    let port = udp.local_addr().unwrap().port();
    let (s, job) = queued_with(&t, hash, Some((port, 4))).await;
    let pos = t.queue_positions()[0];
    assert_eq!(pos.udp.unwrap().port(), port);
    assert_eq!(
        t.reask_udp(pos, allowed(), Instant::now() + TIME).await,
        Err(Ed2kError::Network(NetworkError::Stale))
    );
    drop(s);
    assert!(job.await.unwrap().is_err());
    assert_eq!(
        t.reask_udp(pos, allowed(), Instant::now() + TIME).await,
        Err(Ed2kError::Network(NetworkError::RetryAt(pos.retry_at)))
    );
    advance_by(901).await;
    assert_eq!(
        t.reask_udp(
            pos,
            Arc::new(move |a| a.port() != port),
            Instant::now() + TIME
        )
        .await,
        Err(Ed2kError::Network(NetworkError::Policy))
    );
    let (result, ()) = tokio::join!(t.reask_udp(pos, allowed(), Instant::now() + TIME), async {
        let mut buf = [0; 64];
        let (n, remote) = timeout(TIME, udp.recv_from(&mut buf))
            .await
            .unwrap()
            .unwrap();
        assert_eq!(
            &buf[..n],
            [&[0xc5, 0x90][..], &hash, &[1, 0, 0, 0, 0]].concat()
        );
        let stranger = UdpSocket::bind("127.0.0.1:0").await.unwrap();
        stranger.send_to(&[0xc5, 0x93], remote).await.unwrap();
        for frame in [
            &[0xc5, 0x91, 1][..],
            &[0xc5, 0x91, 2, 0, 0, 1, 0],
            &[0xc5, 0x91, 1, 0, 1, 7, 0],
        ] {
            udp.send_to(frame, remote).await.unwrap();
        }
    });
    assert_eq!(result, Ok(QueueReply::Rank(7)));
    let new = t.queue_positions()[0];
    assert_eq!(new.rank, Some(7));
    assert!(new.retry_at > Instant::now());
    assert_eq!(f.h.network().usage().discoveries, 0);
    f.close().await;
}

#[tokio::test]
async fn udp_round_respects_protocol_pause_and_releases_its_permit() {
    let f = Fixture::new().await;
    let t = f.small(b"abc").await;
    let udp = UdpSocket::bind("127.0.0.1:0").await.unwrap();
    let (s, job) = queued_with(
        &t,
        digest(b"abc"),
        Some((udp.local_addr().unwrap().port(), 3)),
    )
    .await;
    drop(s);
    assert!(job.await.unwrap().is_err());
    advance_by(901).await;
    let pos = t.queue_positions()[0];
    let (result, ()) = tokio::join!(t.reask_udp(pos, allowed(), Instant::now() + TIME), async {
        let mut buf = [0; 64];
        let (n, _) = timeout(TIME, udp.recv_from(&mut buf))
            .await
            .unwrap()
            .unwrap();
        assert_eq!(n, 20);
        for (protocol, active) in [(Protocol::Bt, 1), (Protocol::Ed2k, 0)] {
            f.h.submit(Command::Pause(Target::Protocol(protocol)))
                .await
                .unwrap()
                .wait()
                .await
                .unwrap();
            let usage = f.h.network().usage();
            assert_eq!((usage.discoveries, usage.dialing), (active, active));
        }
    });
    assert_eq!(result, Err(Ed2kError::Cancelled));
    assert!(t.queue_positions().is_empty());
    f.close().await;
}

#[tokio::test]
async fn legacy_udp_negative_replies_never_remove_the_peer_or_skip_cooldown() {
    let f = Fixture::new().await;
    let t = f.small(b"abc").await;
    let udp = UdpSocket::bind("127.0.0.1:0").await.unwrap();
    let (s, job) = queued_with(
        &t,
        digest(b"abc"),
        Some((udp.local_addr().unwrap().port(), 1)),
    )
    .await;
    drop(s);
    assert!(job.await.unwrap().is_err());
    for (op, want) in [(0x93, QueueReply::Full), (0x92, QueueReply::Unavailable)] {
        advance_by(901).await;
        let pos = t.queue_positions()[0];
        let (result, ()) =
            tokio::join!(t.reask_udp(pos, allowed(), Instant::now() + TIME), async {
                let mut buf = [0; 64];
                let (n, remote) = timeout(TIME, udp.recv_from(&mut buf))
                    .await
                    .unwrap()
                    .unwrap();
                assert_eq!(n, 18);
                udp.send_to(&[0xc5, op], remote).await.unwrap();
            });
        assert_eq!(result, Ok(want));
        let new = t.queue_positions()[0];
        assert_eq!(new.address, pos.address);
        assert_eq!(new.rank, None);
        assert_eq!(
            t.reask_udp(new, allowed(), Instant::now() + TIME).await,
            Err(Ed2kError::Network(NetworkError::RetryAt(new.retry_at)))
        );
    }
    f.close().await;
}

#[tokio::test]
async fn udp_timeout_keeps_a_separate_retry_time_for_tcp() {
    let f = Fixture::new().await;
    let t = f.small(b"abc").await;
    let udp = UdpSocket::bind("127.0.0.1:0").await.unwrap();
    let port = udp.local_addr().unwrap().port();
    let (s, job) = queued_with(&t, digest(b"abc"), Some((port, 4))).await;
    drop(s);
    assert!(job.await.unwrap().is_err());
    advance_by(901).await;
    let pos = t.queue_positions()[0];
    let deadline = Instant::now() + Duration::from_secs(60);
    let (result, ()) = tokio::join!(t.reask_udp(pos, allowed(), deadline), async {
        let mut buf = [0; 64];
        timeout(TIME, udp.recv_from(&mut buf))
            .await
            .unwrap()
            .unwrap();
        advance_by(11).await;
    });
    assert_eq!(result, Err(Ed2kError::Timeout));
    assert_eq!(f.h.network().usage().discoveries, 0);
    let new = t.queue_positions()[0];
    assert!(new.retry_at > Instant::now());
    advance_by(10).await;
    assert!(new.retry_at <= Instant::now());
    assert!(matches!(
        t.reask_udp(new, allowed(), deadline).await,
        Err(Ed2kError::Network(NetworkError::RetryAt(at))) if at > deadline
    ));
    f.close().await;
}

async fn handshake(s: &mut TcpStream, hash: Hash, udp: Option<(u16, u8)>) {
    assert_eq!(read(s).await.1, 1);
    let mut greeting = hello(true);
    if let Some((port, version)) = udp {
        let mut data = [2; 16].to_vec();
        data.extend([0, 0, 0, 0, 0x36, 0x12, 2, 0, 0, 0]);
        data.extend([3, 1, 0, 0xfa, 0, 0, 0, version, 3, 1, 0, 0xf9]);
        data.extend(port.to_le_bytes());
        data.extend([0; 8]);
        greeting = packet(BASE, 0x4c, &data);
    }
    s.write_all(&greeting).await.unwrap();
    identify(s, hash).await;
    assert_eq!(read(s).await, (BASE, 0x54, hash.to_vec()));
}

#[tokio::test]
async fn runtime_reasks_disconnected_queue_and_returns_to_tcp_after_udp_loss() {
    use crate::runtime as app;
    use download_kernel::runtime::{Ed2kConfig, Ed2kState};
    let dir = tempfile::tempdir().unwrap();
    let rt = app::open(&dir).await;
    let peer = TcpListener::bind("127.0.0.1:0").await.unwrap();
    let udp = UdpSocket::bind("127.0.0.1:0").await.unwrap();
    let cfg = Ed2kConfig {
        direct: vec![app::addr(&peer)],
        udp_reask: true,
        ..app::settings()
    };
    let mut task = rt
        .add_ed2k(
            app::link(b"abc"),
            dir.path().join("out"),
            Arc::new(cfg),
            false,
        )
        .await
        .unwrap();
    let hash = digest(b"abc");
    let (mut s, _) = timeout(common::TIME, peer.accept()).await.unwrap().unwrap();
    handshake(&mut s, hash, Some((udp.local_addr().unwrap().port(), 4))).await;
    s.write_all(&packet(BASE, 0x5c, &42u32.to_le_bytes()))
        .await
        .unwrap();
    drop(s);
    timeout(common::TIME, async {
        while !task.peers().is_empty()
            || task.queue_positions().first().and_then(|p| p.rank) != Some(42)
        {
            tokio::task::yield_now().await;
        }
    })
    .await
    .unwrap();
    let mut bytes = [0; 64];
    advance_by(890).await;
    assert!(
        timeout(Duration::from_millis(60), udp.recv_from(&mut bytes))
            .await
            .is_err()
    );
    assert!(
        timeout(Duration::from_millis(60), peer.accept())
            .await
            .is_err()
    );
    advance_by(11).await;
    let (n, remote) = timeout(common::TIME, udp.recv_from(&mut bytes))
        .await
        .unwrap()
        .unwrap();
    assert_eq!(
        &bytes[..n],
        [&[0xc5, 0x90][..], &hash, &[1, 0, 0, 0, 0]].concat()
    );
    udp.send_to(&[0xc5, 0x91, 1, 0, 1, 7, 0], remote)
        .await
        .unwrap();
    timeout(common::TIME, async {
        while task.queue_positions()[0].rank != Some(7) {
            tokio::task::yield_now().await;
        }
    })
    .await
    .unwrap();
    advance_by(901).await;
    timeout(common::TIME, udp.recv_from(&mut bytes))
        .await
        .unwrap()
        .unwrap();
    advance_by(11).await;
    assert!(
        timeout(Duration::from_millis(60), peer.accept())
            .await
            .is_err()
    );
    advance_by(10).await;
    app::serve(&peer, b"abc").await;
    app::wait(&mut task, Ed2kState::Sharing).await;
    rt.shutdown().await.unwrap();
}
