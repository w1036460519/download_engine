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
        t.connect(remote, cfg, Instant::now() + TIME).await
    });
    let (mut s, _) = timeout(TIME, listener.accept()).await.unwrap().unwrap();
    let mut hello = [0; 68];
    timeout(TIME, s.read_exact(&mut hello))
        .await
        .unwrap()
        .unwrap();
    let hash = task.torrent().identity().sha256().unwrap()[..20]
        .try_into()
        .unwrap();
    assert_eq!(hello.as_slice(), advertised(hash, THEIR));
    s.write_all(&extended(hash, [3; 20])).await.unwrap();
    assert!(read(&mut s).await.windows(11).any(|w| w == b"6:ut_pexi2e"));
    assert_eq!(read(&mut s).await, [5, 0]);
    pex::report(&mut s, address).await;
    (s, job)
}

#[tokio::test]
async fn pure_v2_magnet_promotes_both_sessions_and_either_can_supply_the_file_alone() {
    let tracker_source = Source::Tracker;
    let dht_source = Source::Dht;
    for disabled in [tracker_source, dht_source] {
        let (a, b, c) = (
            Fixture::new().await,
            Fixture::new().await,
            Fixture::new().await,
        );
        let (seed, data) = v2::dht_seed(&a).await;
        let hash = seed.torrent().identity().sha256().unwrap();
        let server = tracker::server().await;
        let port = tracker::server().await;
        let relay = dht::node(&c, vec![], 6100).await;
        let publisher = dht::node(
            &a,
            vec![relay.local_addr()],
            server.local_addr().unwrap().port(),
        )
        .await;
        let mut publication = publisher.session(&seed).unwrap();
        let deadline = Instant::now() + TIME;
        assert_eq!(publication.next(deadline).await.unwrap().announced, 1);
        let lookup = dht::node(
            &b,
            vec![publisher.local_addr()],
            port.local_addr().unwrap().port(),
        )
        .await;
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
            port: port.local_addr().unwrap().port().try_into().unwrap(),
            ..tracker::settings()
        })
        .unwrap();
        s.enable_tracker(&tracker).unwrap();
        s.enable_dht(&lookup).unwrap();
        publish(&mut s, &site, server.local_addr().unwrap()).await;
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
            Box::pin(async {
                seed.accept(server.accept().await.unwrap().0, mse::required(), deadline)
                    .await
            }),
            Box::pin(p.fetch(cfg, deadline))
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
        assert_eq!(task.torrent().identity().sha256(), Some(hash));
        assert_eq!(p.connect(cfg, deadline).await, Err(BtError::Unsupported));
        let before_pex = single_peer(&s).await;
        assert_eq!(before_pex.sources(), [tracker_source, dht_source]);
        let mut settings = pex::settings();
        settings.peer_id = THEIR;
        settings.port = port.local_addr().unwrap().port().try_into().ok();
        s.enable_pex(settings).await.unwrap();
        let (intro, job) = introduce_v2(&task, server.local_addr().unwrap()).await;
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
            Box::pin(async {
                seed.accept(server.accept().await.unwrap().0, mse::required(), deadline)
                    .await
            }),
            Box::pin(promoted.connect(cfg, deadline))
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
        lookup.shutdown().await;
        publisher.shutdown().await;
        relay.shutdown().await;
        a.close().await;
        b.close().await;
        c.close().await;
    }
}

#[tokio::test]
async fn dual_topic_accepts_only_one_discovery_address() {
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
        s.enable_tracker(&Client::new(settings).unwrap()),
        Err(Failure::Peer(BtError::Handshake))
    );
    s.enable_tracker(&client()).unwrap();
    assert!(s.enable_tracker(&client()).is_err());
    publish(&mut s, &site, target.local_addr().unwrap()).await;
    let peer = single_peer(&s).await;
    assert!(s.disable(TRACKER));
    assert!(peer.sources().is_empty());
    f.close().await;
}
