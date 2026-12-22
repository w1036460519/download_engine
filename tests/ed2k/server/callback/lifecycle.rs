//! 回调从等待发送到接管套接字期间的撤权、超时和资源清理。
use super::*;

#[tokio::test]
async fn timeout_drops_half_hello_and_a_late_reply_cannot_start_a_transfer() {
    let f = Fixture::new().await;
    let task = f.small(b"late").await;
    let (server, l) = (listen().await, listen().await);
    let cfg = listening(&l);
    let (client, mut s) = login_as(&f, &server, cfg, HIGH).await;
    let (track, peers) = discover(
        &client,
        &task,
        &mut s,
        b"late",
        &[(LOW.to_le_bytes(), 4662)],
    )
    .await;
    let net = f.h.network();
    let short = Config {
        idle_timeout: Duration::from_secs(3),
        ..cfg
    };
    let half = async {
        assert_eq!(read(&mut s).await.1, 0x1c);
        let mut p = TcpStream::connect(address(&l)).await.unwrap();
        // 等到帧头已消费才推进虚拟时间，确保超时发生在接收 Hello 正文时。
        let bw = f.h.bandwidth();
        let before = bw.control_usage(Down).bytes.transferred;
        p.write_all(&low_hello(&server, LOW)[..6]).await.unwrap();
        timeout(common::TIME, async {
            while net.usage().inbound == 0 || bw.control_usage(Down).bytes.transferred == before {
                tokio::task::yield_now().await;
            }
        })
        .await
        .unwrap();
        assert_eq!(
            track.callback(&peers[0], cfg, deadline(), pending()).await,
            Err(Ed2kError::Kernel(Error::Busy))
        );
        elapse(4).await;
        eof(&mut p).await;
    };
    let (got, ()) = tokio::join!(
        track.callback(&peers[0], short, deadline(), accept_peer(&l)),
        half
    );
    assert_eq!(got, Err(Ed2kError::Timeout));
    let u = net.usage();
    assert_eq!((u.inbound, u.streams, u.dialing, u.connected), (0, 0, 0, 1));
    let stats = net.stats(net.sources(task.id())[0]).unwrap();
    assert_eq!(
        stats.last_failure,
        Some((Path::ServerCallback, Failure::Timeout))
    );
    let mut late = TcpStream::connect(address(&l)).await.unwrap();
    late.write_all(&low_hello(&server, LOW)).await.unwrap();
    assert!(matches!(
        track
            .callback(&peers[0], cfg, deadline(), accept_peer(&l))
            .await,
        Err(Ed2kError::Network(NetworkError::RetryAt(_)))
    ));
    quiet(&mut s).await;
    quiet(&mut late).await;
    assert_eq!(f.h.snapshot(task.id()).await.unwrap().task.verified, 0);
    client.shutdown().await;
    f.close().await;
}

#[tokio::test]
async fn pause_and_server_reassignment_release_pending_callbacks() {
    let f = Fixture::new().await;
    let task = f.small(b"pause").await;
    let server = listen().await;
    let (client, mut s) = login_as(&f, &server, config(), HIGH).await;
    let (track, peers) = discover(
        &client,
        &task,
        &mut s,
        b"pause",
        &[(LOW.to_le_bytes(), 4662), ((LOW + 1).to_le_bytes(), 4662)],
    )
    .await;
    let (got, ()) = tokio::join!(
        track.callback(&peers[0], config(), deadline(), pending()),
        async {
            assert_eq!(read(&mut s).await.1, 0x1c);
            s.write_all(&packet(BASE, 0x40, &(HIGH + 1).to_le_bytes()))
                .await
                .unwrap();
        }
    );
    assert_eq!(got, Err(Ed2kError::Cancelled));
    let (got, ()) = tokio::join!(
        track.callback(&peers[1], config(), deadline(), pending()),
        async {
            assert_eq!(read(&mut s).await.1, 0x1c);
            command(&f, Command::Pause(Target::Task(task.id()))).await;
        }
    );
    assert_eq!(got, Err(Ed2kError::Cancelled));
    let u = f.h.network().usage();
    assert_eq!((u.inbound, u.streams, u.dialing, u.connected), (0, 0, 0, 1));
    command(&f, Command::Resume(Target::Task(task.id()))).await;
    f.h.management().prepare_task(task.id()).await.unwrap();
    query(&mut s, digest(b"pause"), 5).await;
    s.write_all(&found(digest(b"pause"), &[(LOW.to_le_bytes(), 4662)]))
        .await
        .unwrap();
    report(&track, |r| r.answered.is_some()).await;
    assert_eq!(
        track
            .callback(&peers[0], config(), deadline(), pending())
            .await,
        Err(Ed2kError::Network(NetworkError::Policy))
    );
    client.shutdown().await;
    f.close().await;
}

#[tokio::test]
async fn callback_budget_wait_is_cancelled_without_transmitting_or_accepting() {
    let f = Fixture::new().await;
    let task = f.small(b"limit").await;
    let server = listen().await;
    let (client, mut s) = login_as(&f, &server, config(), HIGH).await;
    let (track, peers) = discover(
        &client,
        &task,
        &mut s,
        b"limit",
        &[(LOW.to_le_bytes(), 4662)],
    )
    .await;
    let bw = f.h.bandwidth();
    time::sleep(Duration::from_millis(2)).await;
    bw.set_control(
        Upload,
        download_kernel::ControlBudget {
            bytes_per_second: 1.try_into().unwrap(),
            burst_bytes: 69.try_into().unwrap(),
            max_message: 69.try_into().unwrap(),
            messages_per_second: 10.try_into().unwrap(),
            burst_messages: 1.try_into().unwrap(),
            max_waiters: 1.try_into().unwrap(),
        },
    )
    .unwrap();
    bw.control_message(
        Upload,
        69,
        &tokio_util::sync::CancellationToken::new(),
        || Ok(()),
    )
    .await
    .unwrap();
    let before = bw.control_usage(Upload).bytes.transferred;
    let (got, ()) = tokio::join!(
        track.callback(&peers[0], config(), deadline(), async {
            panic!("未写出请求不能轮询监听器")
        }),
        async {
            timeout(common::TIME, async {
                while bw.control_usage(Upload).waiting == 0 {
                    tokio::task::yield_now().await;
                }
            })
            .await
            .unwrap();
            command(&f, Command::Remove(task.id())).await;
        }
    );
    assert_eq!(got, Err(Ed2kError::Cancelled));
    quiet(&mut s).await;
    assert_eq!(bw.control_usage(Upload).bytes.transferred, before);
    assert_eq!(bw.control_usage(Upload).waiting, 0);
    client.shutdown().await;
    f.close().await;
}

#[tokio::test]
async fn invitation_is_opt_in_single_use_and_bound_to_the_original_share_grant() {
    let f = Fixture::new().await;
    let task = seed(&f, b"share").await;
    let (server, l) = (listen().await, listen().await);
    let (client, mut s) = login_as(&f, &server, config(), LOW).await;
    let track = client.track(&task, local()).await.unwrap();
    assert_eq!(read(&mut s).await.1, 0x15);
    let mut frames = invitation(&l, Some([3; 16]));
    frames.extend(packet(BASE, 0x34, &[1; 8]));
    s.write_all(&frames).await.unwrap();
    wait(
        &client,
        |state| matches!(state, State::Online(v) if v.statistics.is_some()),
    )
    .await;
    let before = f.h.network().usage().recent_dials;
    let (result, ()) = tokio::join!(biased; track.wait_callback(deadline()), async {
        assert!(matches!(track.wait_callback(deadline()).await, Err(Ed2kError::Kernel(Error::Busy))));
        let mut bad = invitation(&l,Some([2;16]));
        bad[12] = 4;
        bad.extend(packet(BASE,0x35,&[0;7]));
        bad.extend(invitation(&l,None));
        s.write_all(&bad).await.unwrap();
    });
    let offer = result.unwrap();
    assert_eq!(offer.user(), None);
    assert_eq!(offer.address(), address(&l));
    command(&f, Command::Sharing(task.id(), false)).await;
    command(&f, Command::Sharing(task.id(), true)).await;
    assert_eq!(
        offer.serve(config(), deadline()).await,
        Err(Ed2kError::Network(NetworkError::Policy))
    );
    let (result, ()) = tokio::join!(biased; track.wait_callback(deadline()), async {
        s.write_all(&invitation(&l,Some([3;16]))).await.unwrap();
    });
    assert_eq!(
        result.unwrap().serve(config(), deadline()).await,
        Err(Ed2kError::Handshake)
    );
    let (result, ()) = tokio::join!(biased; track.wait_callback(deadline()), async {
        s.write_all(&packet(BASE,0x35,&[10,0,0,2,0x36,0x12])).await.unwrap();
    });
    assert!(matches!(
        result,
        Err(Ed2kError::Network(NetworkError::Policy))
    ));
    assert_eq!(f.h.network().usage().recent_dials, before);
    assert!(
        timeout(Duration::from_millis(30), l.accept())
            .await
            .is_err()
    );
    let (result, ()) = tokio::join!(biased; track.wait_callback(deadline()), async {
        command(&f,Command::Sharing(task.id(),false)).await;
    });
    assert!(matches!(result, Err(Ed2kError::Cancelled)));
    client.shutdown().await;
    f.close().await;
}

#[tokio::test]
async fn no_inbound_capacity_suppresses_requests_and_peer_ip_is_charged_on_arrival() {
    let f = Fixture::new().await;
    let task = f.small(b"ip").await;
    let (server, l) = (listen().await, listen().await);
    let cfg = listening(&l);
    let (client, mut s) = login_as(&f, &server, cfg, HIGH).await;
    let (track, peers) =
        discover(&client, &task, &mut s, b"ip", &[(LOW.to_le_bytes(), 4662)]).await;
    let net = f.h.network();
    let mut limits = common::limits();
    limits.per_ip = 1;
    net.configure(limits, Policy::default()).unwrap();
    assert_eq!(
        track.callback(&peers[0], cfg, deadline(), pending()).await,
        Err(Ed2kError::Network(NetworkError::Capacity))
    );
    assert_eq!(net.usage().recent_dials, 1);
    quiet(&mut s).await;
    limits.inbound = 1;
    net.configure(limits, Policy::default()).unwrap();
    let (got, ()) = tokio::join!(
        track.callback(&peers[0], cfg, deadline(), accept_peer(&l)),
        async {
            assert_eq!(read(&mut s).await.1, 0x1c);
            let mut peer = TcpStream::connect(address(&l)).await.unwrap();
            eof(&mut peer).await;
        }
    );
    assert_eq!(got, Err(Ed2kError::Network(NetworkError::Capacity)));
    assert_eq!(net.usage().inbound, 0);
    client.shutdown().await;
    f.close().await;
}

#[tokio::test]
async fn peer_policy_is_checked_again_before_answering_a_slow_hello() {
    use std::sync::atomic::{AtomicBool, Ordering};
    let f = Fixture::new().await;
    let task = f.small(b"policy").await;
    let (server, l) = (listen().await, listen().await);
    let cfg = listening(&l);
    let (client, mut s) = login_as(&f, &server, cfg, HIGH).await;
    let enabled = Arc::new(AtomicBool::new(true));
    let allowed = enabled.clone();
    let track = client
        .track(
            &task,
            Arc::new(move |a| a.ip().is_loopback() && allowed.load(Ordering::Acquire)),
        )
        .await
        .unwrap();
    query(&mut s, digest(b"policy"), 6).await;
    s.write_all(&found(digest(b"policy"), &[(LOW.to_le_bytes(), 4662)]))
        .await
        .unwrap();
    let r = report(&track, |r| !r.peers.is_empty()).await;
    let (got, ()) = tokio::join!(
        track.callback(&r.peers[0], cfg, deadline(), accept_peer(&l)),
        async {
            assert_eq!(read(&mut s).await.1, 0x1c);
            let mut p = TcpStream::connect(address(&l)).await.unwrap();
            let hello = low_hello(&server, LOW);
            // 入站名额早于握手分配。等帧头已收费、仍在读半帧时再撤权，才能验证答复前的复核。
            let bw = f.h.bandwidth();
            let before = bw.control_usage(Down).bytes.transferred;
            p.write_all(&hello[..10]).await.unwrap();
            timeout(common::TIME, async {
                while bw.control_usage(Down).bytes.transferred == before {
                    tokio::task::yield_now().await;
                }
            })
            .await
            .unwrap();
            assert_eq!(
                bw.control_usage(Down).bytes.transferred - before,
                hello.len() as u128
            );
            assert_eq!(f.h.network().usage().inbound, 1);
            enabled.store(false, Ordering::Release);
            p.write_all(&hello[10..]).await.unwrap();
            eof(&mut p).await;
        }
    );
    assert_eq!(got, Err(Ed2kError::Network(NetworkError::Policy)));
    assert_eq!(f.h.network().usage().inbound, 0);
    client.shutdown().await;
    f.close().await;
}
