//! 通告节奏、撤销和入站监听端口的独立验证。
use super::*;

#[tokio::test]
async fn renegotiation_uses_fresh_snapshot_and_cannot_reset_the_minute_limit() {
    let f = Fixture::new().await;
    let task = f.task(b"data", 4).await;
    let _session = Session::new(
        &task,
        Settings {
            forward: Arc::new(|_, _| true),
            ..settings()
        },
    )
    .await
    .unwrap();
    let (mut a, ja) = dial(&task, THEIR, true).await;
    let (b, jb) = dial(&task, [3; 20], true).await;
    send(&mut a, &negotiate(9)).await;
    let mut expected = read(&mut a).await;
    assert_eq!(&expected[..2], &[20, 9]);
    send(&mut a, &negotiate(0)).await;
    barrier(&mut a).await;
    send(&mut a, &negotiate(13)).await;
    barrier(&mut a).await;
    jump(55).await;
    quiet(&mut a).await;
    jump(6).await;
    expected[1] = 13;
    assert_eq!(read(&mut a).await, expected);
    drop(a);
    drop(b);
    ja.await.unwrap().unwrap();
    jb.await.unwrap().unwrap();
    f.close().await;
}

#[tokio::test]
async fn queued_update_is_discarded_when_peer_disables_pex_or_local_session_closes() {
    for remote in [true, false] {
        let f = Fixture::new().await;
        let task = f.task(b"data", 4).await;
        let session = Session::new(
            &task,
            Settings {
                forward: Arc::new(|_, _| true),
                ..settings()
            },
        )
        .await
        .unwrap();
        let (mut a, ja) = dial(&task, THEIR, true).await;
        let (b, jb) = dial(&task, [3; 20], true).await;
        control::throttle(&f, Upload).await;
        send(&mut a, &negotiate(9)).await;
        let bw = f.h.bandwidth();
        timeout(TIME, async {
            while bw.control_usage(Upload).waiting == 0 {
                tokio::task::yield_now().await;
            }
        })
        .await
        .unwrap();
        if remote {
            send(&mut a, &negotiate(0)).await;
        } else {
            drop(session);
        }
        timeout(TIME, async {
            while bw.control_usage(Upload).waiting != 0 {
                tokio::task::yield_now().await;
            }
        })
        .await
        .unwrap();
        jump(120).await;
        quiet(&mut a).await;
        barrier(&mut a).await;
        drop(a);
        drop(b);
        ja.await.unwrap().unwrap();
        jb.await.unwrap().unwrap();
        f.close().await;
    }
}

#[tokio::test]
async fn incoming_tcp_source_port_is_not_advertised_without_explicit_listening_port() {
    let f = Fixture::new().await;
    let task = f.task(b"data", 4).await;
    let _session = Session::new(
        &task,
        Settings {
            forward: Arc::new(|_, _| true),
            ..settings()
        },
    )
    .await
    .unwrap();
    let (mut a, ja) = dial(&task, THEIR, true).await;
    send(&mut a, &negotiate(7)).await;
    let l = tracker::server().await;
    let mut b = TcpStream::connect(l.local_addr().unwrap()).await.unwrap();
    let (stream, _) = l.accept().await.unwrap();
    let t = task.clone();
    let jb = tokio::spawn(async move { t.accept(stream, cfg([3; 20]), end()).await });
    b.write_all(&extended(task.torrent().info_hash(), [3; 20]))
        .await
        .unwrap();
    b.read_exact(&mut [0; 68]).await.unwrap();
    assert_eq!(&read(&mut b).await[..2], &[20, 0]);
    assert_eq!(read(&mut b).await, [5, 0]);
    quiet(&mut a).await;
    send(&mut b, &ext(0, dict(&[(b"e", int(1)), (b"p", int(6200))]))).await;
    let announced = tracker::compact(([127, 0, 0, 1], 6200).into());
    assert_eq!(
        read(&mut a).await,
        ext(
            7,
            dict(&[(b"added", bytes(&announced)), (b"added.f", bytes(&[1]))])
        )
    );
    drop(a);
    drop(b);
    ja.await.unwrap().unwrap();
    jb.await.unwrap().unwrap();
    f.close().await;
}

#[tokio::test]
async fn hybrid_keeps_plain_v1_and_upgraded_v2_contacts_and_grants_separate() {
    let f = Fixture::new().await;
    let task = hybrid::discovery_task(&f).await;
    let mut session = Session::new(
        &task,
        Settings {
            forward: Arc::new(|_, _| true),
            ..settings()
        },
    )
    .await
    .unwrap();
    let (mut a, ja) = dial_with(&task, THEIR, true, Swarm::V1).await;
    let (mut b, jb) = dial_with(&task, [3; 20], true, Swarm::V2).await;
    let endpoint = ([127, 0, 0, 1], 6205).into();
    for s in [&mut a, &mut b] {
        send(s, &negotiate(9)).await;
        send(s, &update(2, b"added", endpoint)).await;
        barrier(s).await;
    }
    let peers = candidates(&mut session, 2).await;
    assert_eq!(
        peers.iter().map(Peer::swarm).collect::<Vec<_>>(),
        vec![Swarm::V1, Swarm::V2]
    );
    quiet(&mut a).await;
    quiet(&mut b).await;
    drop(a);
    ja.await.unwrap().unwrap();
    assert_eq!(
        peers[0].connect(config(), end()).await,
        Err(BtError::Cancelled)
    );
    assert_eq!(session.peers().unwrap()[0].swarm(), Swarm::V2);
    drop(b);
    jb.await.unwrap().unwrap();
    f.close().await;
}

#[tokio::test]
async fn a_single_reporter_cannot_fill_the_table_or_repeat_a_public_ip_on_other_ports() {
    let handshakes = crate::observe_handshakes();
    let f = Fixture::new().await;
    let task = f.task(b"data", 4).await;
    let session = Session::new(
        &task,
        Settings {
            peer: Arc::new(|a| matches!(a.ip(),std::net::IpAddr::V4(ip) if ip.is_documentation())),
            ..settings()
        },
    )
    .await
    .unwrap();
    let (mut s, job) = dial(&task, THEIR, true).await;
    send(&mut s, &negotiate(5)).await;
    let mut data = Vec::new();
    for n in 1..=10 {
        for port in [6200, 6201] {
            data.extend(tracker::compact(([192, 0, 2, n], port).into()));
        }
    }
    send(&mut s, &ext(2, dict(&[(b"added", bytes(&data))]))).await;
    barrier(&mut s).await;
    let peers = session.peers().unwrap();
    assert_eq!(peers.len(), 4);
    assert_eq!(
        peers
            .iter()
            .map(|p| p.address().ip())
            .collect::<std::collections::HashSet<_>>()
            .len(),
        4
    );
    assert_eq!(handshakes("Plain").1, 1);
    drop(s);
    job.await.unwrap().unwrap();
    f.close().await;
}
