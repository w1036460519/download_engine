//! 多个公开来源从磁力解析一起过渡到正文，混合任务保留独立的寻址版本。
use super::*;

// 纯 v2 的联合发现任务沿用 DHT 已经声明的本机身份。
async fn introduce_v2(task: &Task, address: SocketAddr) -> (TcpStream, Job) {
    let listener = tracker::server().await;
    let remote = listener.local_addr().unwrap();
    let t = task.clone();
    let job = tokio::spawn(async move {
        let cfg = Config {
            peer_id: THEIR,
            expected_peer: Some([3; 20]),
            ..config()
        };
        t.connect_via(Swarm::V2, remote, cfg, Instant::now() + TIME)
            .await
    });
    let (mut s, _) = timeout(TIME, listener.accept()).await.unwrap().unwrap();
    let mut hello = [0; 68];
    timeout(TIME, s.read_exact(&mut hello))
        .await
        .unwrap()
        .unwrap();
    let hash = task.torrent().info_hash_v2().unwrap()[..20]
        .try_into()
        .unwrap();
    assert_eq!(hello.as_slice(), extended(hash, THEIR));
    s.write_all(&extended(hash, [3; 20])).await.unwrap();
    assert!(read(&mut s).await.windows(11).any(|w| w == b"6:ut_pexi2e"));
    assert_eq!(read(&mut s).await, [5, 0]);
    pex::report(&mut s, address).await;
    (s, job)
}

#[tokio::test]
async fn pure_v2_magnet_promotes_both_sessions_and_either_can_supply_the_file_alone() {
    let tracker_source = Source::Tracker(Swarm::V2);
    let dht_source = Source::Dht(Swarm::V2);
    for disabled in [tracker_source, dht_source] {
        let (a, b, c) = (
            Fixture::new().await,
            Fixture::new().await,
            Fixture::new().await,
        );
        let (seed, data) = v2::dht_seed(&a).await;
        let hash = seed.torrent().info_hash_v2().unwrap();
        let server = utp::bind(&a).await;
        let port = utp::bind(&b).await;
        let relay = dht::node(&c, vec![], 6100).await;
        let publisher = dht::node(&a, vec![relay.local_addr()], server.local_addr().port()).await;
        let mut publication = publisher.session(&seed, Swarm::V2).unwrap();
        let deadline = Instant::now() + TIME;
        assert_eq!(publication.next(deadline).await.unwrap().announced, 1);
        let lookup = dht::node(&b, vec![publisher.local_addr()], port.local_addr().port()).await;
        let site = tracker::server().await;
        let endpoint = tracker::endpoint(&site);
        let encoded = url::form_urlencoded::byte_serialize(endpoint.as_bytes()).collect::<String>();
        let pending = magnet::add(
            &b,
            &format!("magnet:?xt=urn:btmh:1220{}&tr={encoded}", hex::encode(hash)),
            false,
        )
        .await;
        let mut s = Session::public_magnet(&pending, THEIR);
        assert_eq!(
            s.enable_pex(pex::settings()).await,
            Err(BtError::Unsupported)
        );
        let tracker = Client::new(download_kernel::bt::tracker::Settings {
            peer_id: THEIR,
            port: port.local_addr().port().try_into().unwrap(),
            ..tracker::settings()
        })
        .unwrap();
        s.enable_tracker(&tracker, Swarm::V2).unwrap();
        s.enable_dht(&lookup, Swarm::V2).unwrap();
        publish(&mut s, &site, Swarm::V2, server.local_addr()).await;
        assert!(matches!(
            s.next(dht_source, deadline).await,
            Ok(Report::Dht { announced: 0, .. })
        ));
        let p = single_peer(&s).await;
        assert_eq!(p.sources(), [tracker_source, dht_source]);
        let cfg = Config {
            peer_id: THEIR,
            expected_peer: Some(OUR),
            ..mse::required()
        };
        let (send, metadata) = tokio::join!(
            Box::pin(seed.accept_utp(&server, mse::required(), deadline)),
            Box::pin(p.fetch_utp(&port, cfg, deadline))
        );
        send.unwrap();
        let task = s
            .bind(
                metadata.unwrap(),
                vec![b.selected("out", data.len() as u64)],
            )
            .await
            .unwrap();
        assert_eq!(task.id(), pending.id());
        assert_eq!(task.torrent().info_hash_v2(), Some(hash));
        assert_eq!(p.connect(cfg, deadline).await, Err(BtError::Unsupported));
        let before_pex = single_peer(&s).await;
        assert_eq!(before_pex.sources(), [tracker_source, dht_source]);
        let mut settings = pex::settings();
        settings.peer_id = THEIR;
        settings.port = port.local_addr().port().try_into().ok();
        s.enable_pex(settings).await.unwrap();
        let (intro, job) = introduce_v2(&task, server.local_addr()).await;
        let promoted = single_peer(&s).await;
        assert_eq!(
            promoted.sources(),
            [tracker_source, dht_source, Source::Pex]
        );
        assert_eq!(before_pex.sources(), [tracker_source, dht_source]);
        assert!(s.disable(Source::Pex));
        drop(intro);
        job.await.unwrap().unwrap();
        assert!(s.disable(disabled));
        let remaining = if disabled == tracker_source {
            dht_source
        } else {
            tracker_source
        };
        assert_eq!(promoted.sources(), [remaining]);
        assert_eq!(s.next(disabled, deadline).await, Err(Failure::Disabled));
        stop_on_completion(&task, &b.h).await;
        let (send, recv) = tokio::join!(
            Box::pin(seed.accept_utp(&server, mse::required(), deadline)),
            Box::pin(promoted.connect_utp(&port, cfg, deadline))
        );
        assert_eq!((send, recv), (Ok(()), Ok(())));
        assert_eq!(fs::read(b.dir.path().join("out")).unwrap(), data);
        if remaining == tracker_source {
            let body = tracker::response(&[]);
            let (r, request) =
                tokio::join!(s.next(remaining, deadline), tracker::reply(&site, &body));
            assert!(matches!(
                r,
                Ok(Report::Tracker {
                    event: Event::Completed,
                    ..
                })
            ));
            assert!(request.contains("event=completed&trackerid=A%2B%26"));
        } else {
            assert_eq!(
                s.next(remaining, deadline).await,
                Err(Failure::Dht(kd::Failure::Closed))
            );
            assert!(
                timeout(Duration::from_millis(20), site.accept())
                    .await
                    .is_err()
            );
        }
        drop(s);
        port.shutdown().await;
        server.shutdown().await;
        lookup.shutdown().await;
        publisher.shutdown().await;
        relay.shutdown().await;
        a.close().await;
        b.close().await;
        c.close().await;
    }
}

#[tokio::test]
async fn hybrid_versions_remain_independent_even_at_identical_socket_addresses() {
    let f = Fixture::new().await;
    let site = tracker::server().await;
    let target = tracker::server().await;
    let raw = tracker::endpoint(&site);
    let url = url::form_urlencoded::byte_serialize(raw.as_bytes()).collect::<String>();
    let uri = format!(
        "magnet:?xt=urn:btih:{}&xt=urn:btmh:1220{}&tr={url}",
        "12".repeat(20),
        "34".repeat(32)
    );
    let pending = magnet::add(&f, &uri, false).await;
    let mut s = Session::public_magnet(&pending, OUR);
    let mut settings = tracker::settings();
    settings.peer_id = THEIR;
    assert_eq!(
        s.enable_tracker(&Client::new(settings).unwrap(), Swarm::V1),
        Err(Failure::Peer(BtError::Handshake))
    );
    for swarm in [Swarm::V1, Swarm::V2] {
        s.enable_tracker(&client(), swarm).unwrap();
        publish(&mut s, &site, swarm, target.local_addr().unwrap()).await;
    }
    let both = s.peers().await.unwrap();
    assert_eq!(both.len(), 2);
    assert_eq!(both[0].swarm(), Swarm::V1);
    assert_eq!(both[1].swarm(), Swarm::V2);
    assert_eq!(both[0].address(), both[1].address());
    assert!(s.disable(TRACKER));
    assert!(both[0].sources().is_empty());
    assert_eq!(single_peer(&s).await.swarm(), Swarm::V2);
    f.close().await;
}
