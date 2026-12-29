//! 连接只接受选定的网络地址。
use super::*;
async fn incoming(t: &Task, hash: [u8; 20], upgrade: bool) -> (TcpStream, Job) {
    let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
    let mut client = TcpStream::connect(listener.local_addr().unwrap())
        .await
        .unwrap();
    let (socket, _) = listener.accept().await.unwrap();
    let task = t.clone();
    let job =
        tokio::spawn(async move { task.accept(socket, config(), Instant::now() + TIME).await });
    let mut hello = handshake(hash, THEIR);
    if upgrade {
        hello[27] = 0x10;
    }
    client.write_all(&hello).await.unwrap();
    (client, job)
}

#[tokio::test]
async fn inbound_negotiation_requires_a_verified_identity_and_advertised_upgrade() {
    let f = Fixture::new().await;
    let sample = Sample::new(false);
    let t = sample.seed(&f).await;
    for offer in [true, false] {
        let (mut s, job) = incoming(&t, t.torrent().info_hash(), offer).await;
        let mut reply = [0; 68];
        timeout(TIME, s.read_exact(&mut reply))
            .await
            .unwrap()
            .unwrap();
        assert_eq!(reply[..], handshake(t.torrent().info_hash(), OUR));
        assert_eq!(read(&mut s).await, [5, 0xc0]);
        drop(s);
        job.await.unwrap().unwrap();
    }
    // 只有升级位或错误的地址均不建立 v2 会话。
    let pure = f.task(b"v1", 2).await;
    for (task, hash) in [(&t, [0; 20]), (&pure, [1; 20])] {
        let (mut s, job) = incoming(task, hash, true).await;
        assert_eq!(job.await.unwrap(), Err(BtError::Handshake));
        assert_eq!(s.read(&mut [0]).await.unwrap(), 0);
    }
    f.close().await;
}

#[tokio::test]
async fn two_kernels_finish_without_tail_padding() {
    let sample = Sample::new(false);
    let a = Fixture::new().await;
    let seed = sample.seed(&a).await;
    let b = Fixture::new().await;
    let download = sample.add(&b).await;
    transfer_between(&seed, &download, &b.h).await;
    assert_eq!(fs::read(b.dir.path().join("one")).unwrap(), b"abc");
    assert_eq!(fs::read(b.dir.path().join("two")).unwrap(), sample.data);
    assert_eq!(
        a.h.snapshot(seed.id()).await.unwrap().task.uploaded,
        3 + sample.data.len() as u128
    );
    a.close().await;
    b.close().await;
}

#[tokio::test]
async fn mse_binds_selected_hash() {
    let sample = Sample::new(true);
    let a = Fixture::new().await;
    let seed = sample.seed(&a).await;
    {
        let b = Fixture::new().await;
        let download = sample.add(&b).await;
        let cfg = mse::required();
        let handshakes = crate::observe_handshakes();
        transfer_with(&seed, &download, &b.h, cfg, cfg).await;
        assert_eq!(fs::read(b.dir.path().join("one")).unwrap(), b"abc");
        assert_eq!(fs::read(b.dir.path().join("two")).unwrap(), sample.data);
        assert_eq!(handshakes("Rc4"), (1, 1));
        b.close().await;
    }
    a.close().await;
}

#[tokio::test]
async fn magnet_preserves_selected_identity_for_both_topic_orders() {
    let sample = Sample::new(true);
    let a = Fixture::new().await;
    let seed = sample.seed(&a).await;
    let v1 = hex::encode(seed.torrent().identity().sha1().unwrap());
    let v2 = hex::encode(digest(&sample.info()));
    for xt in [
        format!("urn:btih:{v1}"),
        format!("urn:btih:{v1}&xt=urn:btmh:1220{v2}"),
        format!("urn:btmh:1220{v2}&xt=urn:btih:{v1}"),
    ] {
        let b = Fixture::new().await;
        let m = magnet::add(&b, &format!("magnet:?xt={xt}&so=2-3,2"), false).await;
        let metadata = magnet::resolve(&seed, &m).await;
        let torrent = metadata.torrent();
        assert_eq!(torrent.identity().sha1(), seed.torrent().identity().sha1());
        assert_eq!(
            torrent.identity().sha256(),
            seed.torrent().identity().sha256()
        );
        assert_eq!(
            m.magnet().selection(torrent).unwrap(),
            [false, false, true, true, false]
        );
        assert_eq!(torrent.files()[2].length, 0);
        assert_eq!(torrent.files()[3].path, ["archive", "clips.zip"]);
        let wrong = download_kernel::bt::Magnet::parse(&format!("magnet:?xt={xt}&so=5")).unwrap();
        assert_eq!(wrong.selection(torrent), Err(BtError::Layout));
        b.close().await;
    }
    a.close().await;
}

#[tokio::test]
async fn full_digest_only_magnet_keeps_file_tree_after_hybrid_metadata_and_restart() {
    let sample = Sample::new(false);
    let raw = sample.info();
    let hash = download_kernel::bt::InfoHash::Sha256(digest(&raw));
    let link = format!("magnet:?xt=urn:btmh:1220{}", hex::encode(hash.as_bytes()));
    let bytes = metainfo(&raw, dict(&[]));
    let a = Fixture::new().await;
    let seed = Torrent::selected(&bytes, hash)
        .unwrap()
        .add(
            &a.h,
            vec![
                a.selected("one", 3),
                a.selected("empty", 0),
                a.selected("two", sample.data.len() as u64),
            ],
            false,
        )
        .await
        .unwrap();
    let b = Fixture::new().await;
    let (mut s, job) = open(&seed).await;
    start(&mut s, 0xc0, 0).await;
    assert_eq!(read(&mut s).await, request(6, 0, 0, 3));
    send(&mut s, &piece(0, 0, b"abc")).await;
    assert_eq!(read(&mut s).await, [4, 0, 0, 0, 0]);
    sample.second(&mut s, true).await;
    assert_eq!(read(&mut s).await, [4, 0, 0, 0, 1]);
    assert_eq!(read(&mut s).await, [3]);
    drop(s);
    job.await.unwrap().unwrap();
    let pending = magnet::add(&b, &link, false).await;
    let fetched = magnet::resolve(&seed, &pending).await;
    assert_eq!(fetched.torrent().identity(), hash);
    assert_eq!(fetched.torrent().files().len(), 3);
    let id = pending.id();
    pending
        .bind(
            fetched.into_torrent(),
            vec![
                b.selected("one", 3),
                b.selected("empty", 0),
                b.selected("two", sample.data.len() as u64),
            ],
        )
        .await
        .unwrap();
    let b = Fixture::open(b.close().await).await;
    let restored = magnet::add(&b, &link, false).await;
    assert_eq!(restored.id(), id);
    let t = restored
        .bind(
            Torrent::selected(&bytes, hash).unwrap(),
            vec![
                b.selected("one", 3),
                b.selected("empty", 0),
                b.selected("two", sample.data.len() as u64),
            ],
        )
        .await
        .unwrap();
    assert_eq!(t.torrent().identity(), hash);
    b.close().await;
    a.close().await;
}
