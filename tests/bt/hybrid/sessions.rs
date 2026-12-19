//! 握手升级局限于本连接。两个网络共用选片、计量和完成状态。
use super::*;

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn simultaneous_swarms_claim_distinct_pieces_and_share_both_directions() {
    let f = Fixture::new().await;
    let sample = Sample::new(true);
    let task = sample.add(&f).await;
    let (mut old, j1) = open(&task, Swarm::V1, Swarm::V1).await;
    start(&mut old, 0xc0, 0).await;
    assert_eq!(read(&mut old).await, request(6, 0, 0, 3));
    let other = sample.add(&f).await;
    assert_eq!(other.id(), task.id());
    let (mut new, j2) = open(&other, Swarm::V2, Swarm::V2).await;
    start(&mut new, 0xc0, 0).await;
    assert_eq!(read(&mut new).await, sample.proof(21));
    send(&mut old, &piece(0, 0, b"abc")).await;
    for channel in [&mut old, &mut new] {
        assert_eq!(read(channel).await, [4, 0, 0, 0, 0]);
    }
    assert_eq!(read(&mut old).await, [3]);
    // 从 v1 得到的片在通过双重校验后，可以被 v2 对端立即读取。
    send(&mut new, &[2]).await;
    assert_eq!(read(&mut new).await, [1]);
    send(&mut new, &request(6, 0, 0, 3)).await;
    assert_eq!(read(&mut new).await, piece(0, 0, b"abc"));
    send(&mut new, &sample.proof(22)).await;
    sample.second(&mut new, false).await;
    for channel in [&mut old, &mut new] {
        assert_eq!(read(channel).await, [4, 0, 0, 0, 1]);
    }
    assert_eq!(read(&mut new).await, [3]);
    send(&mut old, &[2]).await;
    assert_eq!(read(&mut old).await, [1]);
    // v1 可以读取声明的填充，v2 的实际尾片不能越界。虚拟零消耗带宽但不增加分享量。
    send(&mut old, &request(6, 1, LEAF as u32, 5)).await;
    assert_eq!(read(&mut old).await, piece(1, LEAF as u32, b"end\0\0"));
    send(&mut old, &request(6, 0, 3, 3)).await;
    assert_eq!(read(&mut old).await, piece(0, 3, &[0; 3]));
    send(&mut new, &request(6, 0, 3, 1)).await;
    assert_eq!(j2.await.unwrap(), Err(BtError::Wire));
    drop(old);
    j1.await.unwrap().unwrap();
    let state = f.h.snapshot(task.id()).await.unwrap().task;
    let bytes = 3 + sample.data.len() as u64;
    assert_eq!(
        (
            state.download,
            state.selected_size,
            state.recoverable,
            state.shareable,
            state.uploaded
        ),
        (Download::Completed, Some(bytes), bytes, bytes, 6)
    );
    assert_eq!(
        f.h.bandwidth().usage(Scope::Direction(Upload)).transferred,
        11
    );
    assert_eq!(
        f.h.bandwidth().usage(Scope::Direction(Down)).transferred,
        u128::from(bytes)
    );
    assert_eq!(fs::read(f.dir.path().join("two")).unwrap(), sample.data);
    f.close().await;
}

#[tokio::test]
async fn outgoing_offer_switches_only_on_the_v2_reply_and_never_downgrades_direct_v2() {
    let f = Fixture::new().await;
    let sample = Sample::new(false);
    let t = sample.add(&f).await;
    let (mut peer, job) = open(&t, Swarm::V1, Swarm::V2).await;
    start(&mut peer, 0x40, 0).await;
    sample.second(&mut peer, true).await;
    assert_eq!(read(&mut peer).await, [4, 0, 0, 0, 1]);
    assert_eq!(read(&mut peer).await, [3]);
    drop(peer);
    job.await.unwrap().unwrap();
    let (mut peer, job) = open(&t, Swarm::V1, Swarm::V1).await;
    assert_eq!(read(&mut peer).await, [5, 0x40]);
    send(&mut peer, &sample.proof(21)).await;
    assert_eq!(job.await.unwrap(), Err(BtError::Wire));
    let (mut peer, job) = open(&t, Swarm::V2, Swarm::V1).await;
    assert!(job.await.unwrap().is_err());
    assert_eq!(peer.read(&mut [0]).await.unwrap(), 0);
    f.close().await;
}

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
    for (initial, offer, chosen) in [
        (Swarm::V1, false, Swarm::V1),
        (Swarm::V1, true, Swarm::V2),
        (Swarm::V2, false, Swarm::V2),
    ] {
        let (mut s, job) = incoming(&t, address(&t, initial), offer).await;
        let mut reply = [0; 68];
        timeout(TIME, s.read_exact(&mut reply))
            .await
            .unwrap()
            .unwrap();
        assert_eq!(reply[..], handshake(address(&t, chosen), OUR));
        assert_eq!(read(&mut s).await, [5, 0xc0]);
        if chosen == Swarm::V2 {
            send(&mut s, &sample.proof(21)).await;
            assert_eq!(read(&mut s).await, sample.proof(22));
        }
        drop(s);
        job.await.unwrap().unwrap();
    }
    // 只有升级位或错误的地址均不建立 v2 会话。
    let pure = f.task(b"v1", 2).await;
    for (task, hash) in [(&t, [0; 20]), (&pure, pure.torrent().info_hash())] {
        let (mut s, job) = incoming(task, hash, true).await;
        assert_eq!(job.await.unwrap(), Err(BtError::Handshake));
        assert_eq!(s.read(&mut [0]).await.unwrap(), 0);
    }
    let l = TcpListener::bind("127.0.0.1:0").await.unwrap();
    assert_eq!(
        pure.connect_via(
            Swarm::V2,
            l.local_addr().unwrap(),
            config(),
            Instant::now() + TIME
        )
        .await,
        Err(BtError::Unsupported)
    );
    f.close().await;
}

#[tokio::test]
async fn two_kernels_upgrade_and_finish_without_tail_padding() {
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
async fn mse_binds_initial_hash_before_upgrade_or_direct_v2() {
    let sample = Sample::new(true);
    let a = Fixture::new().await;
    let seed = sample.seed(&a).await;
    for initial in [Swarm::V1, Swarm::V2] {
        let b = Fixture::new().await;
        let download = sample.add(&b).await;
        let cfg = mse::required();
        transfer_with(&seed, &download, &b.h, cfg, cfg, Some(initial)).await;
        assert_eq!(fs::read(b.dir.path().join("one")).unwrap(), b"abc");
        assert_eq!(fs::read(b.dir.path().join("two")).unwrap(), sample.data);
        assert!(download.received_only_via_mse());
        assert_eq!(b.h.bt_handshakes().outgoing.mse_rc4, 1);
        b.close().await;
    }
    assert_eq!(a.h.bt_handshakes().incoming.mse_rc4, 2);
    a.close().await;
}

#[tokio::test]
async fn magnet_preserves_real_file_selection_and_empty_indices_in_both_swarms() {
    let sample = Sample::new(true);
    let a = Fixture::new().await;
    let seed = sample.seed(&a).await;
    let v1 = hex::encode(seed.torrent().info_hash_v1().unwrap());
    let v2 = hex::encode(seed.torrent().info_hash_v2().unwrap());
    for (initial, xt) in [
        (Swarm::V1, format!("urn:btih:{v1}")),
        (Swarm::V1, format!("urn:btih:{v1}&xt=urn:btmh:1220{v2}")),
        (Swarm::V2, format!("urn:btmh:1220{v2}")),
    ] {
        let b = Fixture::new().await;
        let m = magnet::add(&b, &format!("magnet:?xt={xt}&so=1-2,2"), false).await;
        let metadata = magnet::resolve(&seed, &m, initial).await;
        let torrent = metadata.torrent();
        assert_eq!(torrent.info_hash_v1(), seed.torrent().info_hash_v1());
        assert_eq!(torrent.info_hash_v2(), seed.torrent().info_hash_v2());
        assert_eq!(m.magnet().selection(torrent).unwrap(), [false, true, true]);
        assert_eq!(torrent.files()[1].length, 0);
        assert_eq!(torrent.files()[2].path, ["clips.zip"]);
        let wrong = download_kernel::bt::Magnet::parse(&format!("magnet:?xt={xt}&so=3")).unwrap();
        assert_eq!(wrong.selection(torrent), Err(BtError::Layout));
        b.close().await;
    }
    a.close().await;
}
