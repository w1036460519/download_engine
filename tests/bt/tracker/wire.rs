//! HTTP、HTTPS、UDP 通告互通及异常分帧。

use super::*;
use tokio::net::UdpSocket;

/// 结算发生在发起请求与取到报告之间，按单调时钟验证实际等待秒数。
fn assert_next_delay(report: &Report, started: Instant, seconds: u64) {
    let delay = Duration::from_secs(seconds);
    assert!((started + delay..=Instant::now() + delay).contains(&report.next.unwrap()));
}

#[tokio::test]
async fn https_requires_trusted_chain_and_accepts_chunked_dictionary_and_ipv6() {
    let f = Fixture::new().await;
    let l = server().await;
    let url = endpoint(&l).replacen("http:", "https:", 1);
    let (task, mut session) = setup(&f, &[url], false).await;
    let tls = crate::tls::tls_server(vec![b"http/1.1".to_vec()]);
    let (result, ()) = tokio::join!(session.next(Instant::now() + TIME), async {
        let (s, _) = timeout(TIME, l.accept()).await.unwrap().unwrap();
        assert!(tls.accept(s).await.is_err());
    });
    assert!(result.is_err());
    let failed = statuses(&f.h, task.id())[0].traffic;
    drop(session);
    let client = Client::with_trusted_roots(settings(), vec![crate::tls::CERT.to_vec()]).unwrap();
    let mut session = client.session(&task, Swarm::V1).unwrap();
    let started = Instant::now();
    let (result, ()) = tokio::join!(session.next(Instant::now() + TIME), async {
        let (s, _) = timeout(TIME, l.accept()).await.unwrap().unwrap();
        let mut socket = tls.accept(s).await.unwrap();
        assert!(head(&mut socket).await.contains("&event=started"));
        let peer = dict(&[
            (b"ip", bytes(b"127.0.0.1")),
            (b"peer id", bytes(&THEIR)),
            (b"port", int(6999)),
        ]);
        let list = [&b"l"[..], &peer, b"e"].concat();
        let mut v6 = std::net::Ipv6Addr::LOCALHOST.octets().to_vec();
        v6.extend(7881u16.to_be_bytes());
        let body = dict(&[
            (b"peers", list),
            (b"peers6", bytes(&v6)),
            (b"interval", int(30)),
            (b"min interval", int(200)),
            (b"complete", int(27)),
            (b"incomplete", int(0)),
        ]);
        socket
            .write_all(b"HTTP/1.1 200 OK\r\nTransfer-Encoding: chunked\r\n\r\n")
            .await
            .unwrap();
        for part in body.chunks(31) {
            socket
                .write_all(format!("{:x}\r\n", part.len()).as_bytes())
                .await
                .unwrap();
            socket.write_all(part).await.unwrap();
            socket.write_all(b"\r\n").await.unwrap();
        }
        socket.write_all(b"0\r\n\r\n").await.unwrap();
        socket.shutdown().await.unwrap();
    });
    let report = result.unwrap();
    assert_eq!(report.peers.len(), 2);
    let traffic = f.h.bandwidth().bt_traffic();
    let status = statuses(&f.h, task.id())[0];
    assert_eq!(
        (status.interval, status.min_interval),
        (Some(30), Some(200))
    );
    assert_eq!((status.seeders, status.leechers), (Some(27), Some(0)));
    assert!(status.last_announce_at.is_some());
    let success = status.traffic;
    assert_eq!(traffic.total.received, failed.received + success.received);
    assert_eq!(traffic.total.sent, failed.sent + success.sent);
    assert_eq!(traffic.total, traffic.tracker_http);
    assert!(traffic.total.received > 0 && traffic.total.sent > 0);
    assert_eq!(traffic.body, Default::default());
    assert_eq!(report.peers[0].address(), "127.0.0.1:6999".parse().unwrap());
    assert_eq!(report.peers[1].address(), "[::1]:7881".parse().unwrap());
    assert_next_delay(&report, started, 200);
    let mut cfg = config();
    cfg.expected_peer = Some([8; 20]);
    assert_eq!(
        report.peers[0].connect(cfg, Instant::now() + TIME).await,
        Err(BtError::Handshake)
    );
    f.close().await;
}

#[tokio::test]
async fn redirects_credentials_and_invalid_responses_never_publish_peers_or_trigger_immediate_retry()
 {
    let f = Fixture::new().await;
    let l = server().await;
    let dest = server().await;
    let url = endpoint(&l);
    let forbidden = torrent(
        &[
            format!("{url}&%69nfo_hash=abc"),
            "udp://user:pw@127.0.0.1:55".into(),
        ],
        true,
    );
    assert!(forbidden.trackers().is_empty());
    let (_task, mut session) = setup(&f, &[url], false).await;
    let (result, ()) = tokio::join!(session.next(Instant::now() + TIME), async {
        let (mut socket, _) = timeout(TIME, l.accept()).await.unwrap().unwrap();
        head(&mut socket).await;
        socket
            .write_all(
                format!(
                    "HTTP/1.1 302 Found\r\nLocation: {}\r\nContent-Length: 0\r\n\r\n",
                    endpoint(&dest)
                )
                .as_bytes(),
            )
            .await
            .unwrap();
    });
    assert_eq!(result.err(), Some(Failure::Rejected));
    assert!(
        timeout(Duration::from_millis(20), dest.accept())
            .await
            .is_err()
    );
    for (body, expected) in [
        (response(b"short"), Failure::Malformed),
        (
            b"d8:intervali1e8:intervali2e5:peers0:e".to_vec(),
            Failure::Malformed,
        ),
        (
            b"d14:failure reason11:secret-texte".to_vec(),
            Failure::Rejected,
        ),
        (
            b"d8:intervali60e5:peers0:eextra".to_vec(),
            Failure::Malformed,
        ),
    ] {
        assert_eq!(
            session
                .next(Instant::now() + Duration::from_millis(10))
                .await
                .err(),
            Some(Failure::Timeout)
        );
        jump(1024).await;
        let (result, _) = tokio::join!(session.next(Instant::now() + TIME), reply(&l, &body));
        assert_eq!(result.err(), Some(expected));
    }
    f.close().await;
}

#[tokio::test]
async fn udp_checks_transactions_forwards_url_data_and_uses_only_v2_prefix() {
    let f = Fixture::new().await;
    let tracker = UdpSocket::bind("127.0.0.1:0").await.unwrap();
    let url = format!(
        "udp://{}/announce?ticket=abc",
        tracker.local_addr().unwrap()
    );
    let hash: [u8; 32] = std::array::from_fn(|i| i as u8);
    let link = format!(
        "magnet:?xt=urn:btmh:1220{}&tr={}",
        hex::encode(hash),
        percent_encoding::utf8_percent_encode(&url, percent_encoding::NON_ALPHANUMERIC)
    );
    let pending = magnet::add(&f, &link, false).await;
    let client = Client::new(settings()).unwrap();
    let mut session = client.public_magnet(&pending, Swarm::V2).unwrap();
    let started = Instant::now();
    let (result, ()) = tokio::join!(session.next(Instant::now() + TIME), async {
        let mut buf = [0u8; 1300];
        let (n, source) = timeout(TIME, tracker.recv_from(&mut buf))
            .await
            .unwrap()
            .unwrap();
        assert_eq!(n, 16);
        assert!(statuses(&f.h, pending.id())[0].last_announce_at.is_some());
        assert_eq!(&buf[..8], &0x41727101980u64.to_be_bytes());
        assert_eq!(&buf[8..12], &[0; 4]);
        let mut connect = buf[8..16].to_vec();
        connect.extend([7; 8]);
        connect[7] ^= 1;
        tracker.send_to(&connect, source).await.unwrap();
        connect[7] ^= 1;
        tracker.send_to(&connect, source).await.unwrap();
        let (n, remote) = timeout(TIME, tracker.recv_from(&mut buf))
            .await
            .unwrap()
            .unwrap();
        assert_eq!(source, remote);
        assert_eq!(&buf[..8], &[7; 8]);
        assert_eq!(&buf[8..12], &1u32.to_be_bytes());
        assert_eq!(&buf[16..36], &hash[..20]);
        assert_eq!(&buf[36..56], &OUR);
        assert_eq!(&buf[64..72], &1u64.to_be_bytes());
        assert_eq!(&buf[80..84], &2u32.to_be_bytes());
        assert_eq!(&buf[96..98], &6881u16.to_be_bytes());
        assert_eq!(buf[98], 2);
        assert_eq!(usize::from(buf[99]), n - 100);
        assert_eq!(&buf[100..n], b"/announce?ticket=abc");
        let mut response = buf[8..16].to_vec();
        response.extend(120u32.to_be_bytes());
        response.extend(13u32.to_be_bytes());
        response.extend(42u32.to_be_bytes());
        response.extend([127, 0, 0, 1, 0x1a, 0xe1]);
        response[7] ^= 1;
        tracker.send_to(&response, source).await.unwrap();
        response[7] ^= 1;
        tracker.send_to(&response, source).await.unwrap();
    });
    let report = result.unwrap();
    assert_eq!(report.peers.len(), 1);
    assert_eq!(report.peers[0].address(), "127.0.0.1:6881".parse().unwrap());
    assert_next_delay(&report, started, 120);
    assert_eq!(
        f.h.bandwidth().control_usage(Upload).messages.transferred,
        2
    );
    assert_eq!(f.h.bandwidth().control_usage(Down).messages.transferred, 4);
    // 套接字收到了两个事务号不匹配的包，协议层丢弃后也要计入。
    let traffic = f.h.bandwidth().bt_traffic();
    let status = statuses(&f.h, pending.id())[0];
    assert_eq!(status.swarm, Swarm::V2);
    assert_eq!((status.interval, status.min_interval), (Some(120), None));
    assert_eq!((status.seeders, status.leechers), (Some(42), Some(13)));
    assert_eq!(status.traffic, traffic.tracker_udp);
    assert_eq!(traffic.total, traffic.tracker_udp);
    assert_eq!(traffic.total.received, 2 * (16 + 26));
    assert_eq!(
        traffic.total.sent,
        16 + 100 + b"/announce?ticket=abc".len() as u128
    );
    assert_eq!(traffic.body, Default::default());
    f.h.network().network_changed().unwrap();
    assert_eq!(
        report.peers[0]
            .fetch(config(), Instant::now() + TIME)
            .await
            .err(),
        Some(BtError::Cancelled)
    );
    f.close().await;
}

#[tokio::test]
async fn udp_retries_on_loss_and_renews_expired_connection_id() {
    let f = Fixture::new().await;
    let mut limits = common::limits();
    limits.attempt_timeout = Duration::from_secs(120);
    limits.timeout = limits.attempt_timeout;
    f.h.network().configure(limits, Default::default()).unwrap();
    let tracker = UdpSocket::bind("127.0.0.1:0").await.unwrap();
    let url = format!("udp://{}/announce", tracker.local_addr().unwrap());
    let (_, mut session) = setup(&f, &[url], false).await;
    let job = tokio::spawn(async move {
        session
            .next(Instant::now() + Duration::from_secs(150))
            .await
    });
    let mut data = [0; 1200];
    for round in 1..=2 {
        let (n, remote) = timeout(TIME, tracker.recv_from(&mut data))
            .await
            .unwrap()
            .unwrap();
        assert_eq!(n, 16);
        let mut reply = data[8..16].to_vec();
        reply.extend([round; 8]);
        tracker.send_to(&reply, remote).await.unwrap();
        let (n, source) = timeout(TIME, tracker.recv_from(&mut data))
            .await
            .unwrap()
            .unwrap();
        assert_eq!(source, remote);
        assert!(n >= 98);
        assert_eq!(&data[..8], &[round; 8]);
        if round == 1 {
            let original = data[..n].to_vec();
            jump(16).await;
            let (n, _) = timeout(TIME, tracker.recv_from(&mut data))
                .await
                .unwrap()
                .unwrap();
            assert_eq!(original, data[..n]);
            jump(46).await;
        } else {
            let mut ok = data[8..16].to_vec();
            ok.extend(120u32.to_be_bytes());
            ok.extend([0; 8]);
            tracker.send_to(&ok, source).await.unwrap();
        }
    }
    assert_eq!(job.await.unwrap().unwrap().event, Event::Started);
    f.close().await;
}

#[tokio::test]
async fn retry_in_minutes_delays_only_the_rejected_site() {
    let f = Fixture::new().await;
    let (a, b) = (server().await, server().await);
    let (task, mut session) = setup(&f, &[endpoint(&a), endpoint(&b)], false).await;
    let denied = dict(&[(b"failure reason", bytes(b"busy")), (b"retry in", int(5))]);
    let ok = response(&[]);
    let (report, _, _) = tokio::join!(
        session.next(Instant::now() + TIME),
        reply(&a, &denied),
        async {
            // 先让拒绝结果结算，避免第二站先返回导致第一站仍在途。
            timeout(TIME, async {
                while statuses(&f.h, task.id())[0].failures == 0 {
                    tokio::task::yield_now().await;
                }
            })
            .await
            .unwrap();
            reply(&b, &ok).await
        }
    );
    assert!(report.is_ok());
    let rejected = statuses(&f.h, task.id())[0];
    assert_eq!(rejected.interval, None);
    assert_eq!(rejected.retry_interval, Some(300));
    jump(65).await;
    // 第二站成功后等待 600 秒，此后只有第一站到期。
    let long = dict(&[(b"interval", int(600)), (b"peers", bytes(&[]))]);
    let (report, _) = announce(&b, &mut session, &long).await;
    let remaining = report
        .next
        .unwrap()
        .saturating_duration_since(Instant::now());
    assert!((230..=235).contains(&remaining.as_secs()));
    assert_eq!(statuses(&f.h, task.id())[0].requests, 1);
    assert!(
        timeout(Duration::from_millis(20), a.accept())
            .await
            .is_err()
    );
    jump(240).await;
    let (report, _) = announce(&a, &mut session, &ok).await;
    assert!(report.peers.is_empty());
    assert_eq!(statuses(&f.h, task.id())[0].consecutive_failures, 0);
    assert_eq!(statuses(&f.h, task.id())[0].retry_interval, None);
    f.close().await;
}

#[tokio::test]
async fn rejection_preserves_last_success_and_bad_optional_fields_do_not_drop_peers() {
    let f = Fixture::new().await;
    let l = server().await;
    let (task, mut session) = setup(&f, &[endpoint(&l)], false).await;
    let ok = dict(&[
        (b"interval", int(1)),
        (b"min interval", int(30)),
        (b"complete", int(17)),
        (b"incomplete", int(4)),
        (b"peers", bytes(&[])),
    ]);
    let started = Instant::now();
    let (report, _) = announce(&l, &mut session, &ok).await;
    assert_next_delay(&report, started, 60);
    jump(65).await;
    let denied = dict(&[
        (b"failure reason", bytes(b"busy")),
        (b"retry in", bytes(b"5")),
    ]);
    let (result, _) = tokio::join!(session.next(Instant::now() + TIME), reply(&l, &denied));
    assert!(matches!(result, Err(Failure::Rejected)));
    let rejected = statuses(&f.h, task.id())[0];
    assert_eq!(
        (rejected.interval, rejected.min_interval),
        (Some(1), Some(30))
    );
    assert_eq!((rejected.seeders, rejected.leechers), (Some(17), Some(4)));
    assert_eq!(rejected.retry_interval, Some(300));

    jump(301).await;
    let invalid = dict(&[
        (b"interval", int(180)),
        (b"min interval", bytes(b"bad")),
        (b"complete", bytes(b"unknown")),
        (b"incomplete", b"i4294967296e".to_vec()),
        (b"peers", bytes(&[127, 0, 0, 1, 0x1a, 0xe1])),
    ]);
    let started = Instant::now();
    let (report, _) = announce(&l, &mut session, &invalid).await;
    assert_next_delay(&report, started, 180);
    assert_eq!(report.peers.len(), 1);
    let recovered = statuses(&f.h, task.id())[0];
    assert_eq!(
        (recovered.interval, recovered.min_interval),
        (Some(180), None)
    );
    assert_eq!((recovered.seeders, recovered.leechers), (None, None));
    assert_eq!(recovered.retry_interval, None);
    f.close().await;
}

#[tokio::test]
async fn retry_never_disables_only_this_session() {
    let f = Fixture::new().await;
    let l = server().await;
    let (task, mut session) = setup(&f, &[endpoint(&l)], false).await;
    let denied = dict(&[
        (b"failure reason", bytes(b"busy")),
        (b"retry in", bytes(b"never")),
    ]);
    let (result, _) = tokio::join!(session.next(Instant::now() + TIME), reply(&l, &denied));
    assert!(matches!(result, Err(Failure::Rejected)));
    assert_eq!(statuses(&f.h, task.id())[0].next_at_ms, None);
    assert_eq!(statuses(&f.h, task.id())[0].retry_interval, None);
    jump(604801).await;
    let _ = session
        .next(Instant::now() + Duration::from_millis(20))
        .await;
    assert!(
        timeout(Duration::from_millis(20), l.accept())
            .await
            .is_err()
    );
    drop(session);
    let mut resumed = Client::new(settings())
        .unwrap()
        .session(&task, Swarm::V1)
        .unwrap();
    announce(&l, &mut resumed, &response(&[])).await;
    f.close().await;
}
