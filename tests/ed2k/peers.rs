use super::*;

#[tokio::test]
async fn first_download_stays_paused_across_duplicate_add_and_restart() {
    use download_kernel::network::NetworkError;

    let mut f = Fixture::new().await;
    let raw = url(4, digest(b"data"));
    let first = Link::parse(&raw)
        .unwrap()
        .add(&f.h, f.dir.path().join("out"), true)
        .await
        .unwrap();
    let id = first.id();
    drop(first);
    let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
    let address = listener.local_addr().unwrap();
    for restart in [false, true] {
        if restart {
            f = Fixture::open(f.close().await).await;
        }
        // 再次添加使用默认启动选项，不能覆盖已经持久化的暂停意图。
        let task = f.add(&raw).await;
        assert_eq!(task.id(), id);
        let state = f.h.snapshot(id).await.unwrap().task;
        assert!(state.paused);
        assert_eq!(state.download, Download::Paused);
        tokio::select! {
            biased;
            _ = listener.accept() => panic!("暂停的首项不应拨号"),
            result = task.connect(address, config(), Instant::now() + TIME) => {
                assert_eq!(result, Err(Ed2kError::Network(NetworkError::Control(Error::Paused))));
            }
        }
        assert_eq!(
            f.h.bandwidth().control_usage(Upload).messages.transferred,
            0
        );
        assert!(f.bytes().is_empty());
    }
    f.close().await;
}

#[tokio::test]
async fn waiting_peer_reclaims_part_after_first_peer_disconnects_mid_frame() {
    let f = Fixture::new().await;
    let t = f.small(b"data").await;
    let root = digest(b"data");
    let (mut first, failed) = start(&t, root).await;
    let req = (BASE, 0x47, ranges(root, 0, 4));
    assert_eq!(read(&mut first).await, req);
    let (mut next, done) = start(&t, root).await;
    // 同一套接字上的反向查询作为屏障，确认第二个对端已经获准开始下载。
    next.write_all(&packet(BASE, 0x4f, &root)).await.unwrap();
    assert_eq!(read(&mut next).await, (BASE, 0x48, root.to_vec()));
    assert_eq!(t.peers().len(), 2);
    assert_eq!(f.h.window_usage().requests, 1);
    let mut broken = response(root, 0, b"bad!");
    broken.truncate(broken.len() - 2);
    first.write_all(&broken).await.unwrap();
    drop(first);
    assert_eq!(
        failed.await.unwrap(),
        Err(Ed2kError::Io(io::ErrorKind::UnexpectedEof))
    );
    assert_eq!(read(&mut next).await, req);
    assert_eq!(f.h.snapshot(t.id()).await.unwrap().task.shareable, 0);
    next.write_all(&response(root, 0, b"data")).await.unwrap();
    assert_eq!(read(&mut next).await.1, 0x56);
    done.await.unwrap().unwrap();
    assert_eq!(f.bytes(), b"data");
    assert_eq!(f.h.bandwidth().usage(Scope::Direction(Down)).transferred, 6);
    assert!(t.peers().is_empty());
    f.close().await;
}

#[tokio::test]
async fn three_ranges_per_request_stop_exactly_at_the_configured_share_ratio() {
    let f = Fixture::new().await;
    let t = seed(&f, b"data").await;
    let root = digest(b"data");
    f.h.submit(Command::Policy(
        t.id(),
        download_kernel::SharePolicy::Ratio(3.try_into().unwrap()),
    ))
    .await
    .unwrap()
    .wait()
    .await
    .unwrap();
    let (mut s, job) = inbound(&t).await;
    s.write_all(&packet(BASE, 0x54, &root)).await.unwrap();
    assert_eq!(read(&mut s).await.1, 0x60);
    assert_eq!(read(&mut s).await, (BASE, 0x55, vec![]));
    let mut asks = root.to_vec();
    for n in [0u32, 1, 2, 1, 2, 4] {
        asks.extend(n.to_le_bytes());
    }
    for _ in 0..3 {
        s.write_all(&packet(BASE, 0x47, &asks)).await.unwrap();
        for (start, body) in [(0, &b"d"[..]), (1, b"a"), (2, b"ta")] {
            let (p, code, bytes) = read(&mut s).await;
            assert_eq!(packet(p, code, &bytes), response(root, start, body));
        }
    }
    assert_eq!(
        timeout(TIME, s.read(&mut [0; 1])).await.unwrap().unwrap(),
        0
    );
    job.await.unwrap().unwrap();
    let state = f.h.snapshot(t.id()).await.unwrap().task;
    assert_eq!((state.share, state.uploaded), (Share::TargetReached, 12));
    f.close().await;
}

#[tokio::test]
async fn remote_queue_has_no_download_window_and_remove_closes_the_connection() {
    let f = Fixture::new().await;
    let t = f.small(b"abc").await;
    let root = digest(b"abc");
    let (mut s, job) = dial(&t).await;
    identify(&mut s, root).await;
    assert_eq!(read(&mut s).await.1, 0x54);
    for (rank, frame) in [
        (77, packet(BASE, 0x5c, &77u32.to_le_bytes())),
        (2, packet(EXT, 0x60, &[2, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0])),
    ] {
        s.write_all(&frame).await.unwrap();
        timeout(TIME, async {
            while !t
                .peers()
                .iter()
                .any(|(_, state)| *state == PeerState::Queued(Some(rank)))
            {
                tokio::task::yield_now().await;
            }
        })
        .await
        .unwrap();
        assert_eq!(f.h.window_usage().bytes, 0);
        assert_eq!(f.h.active().await.unwrap().downloads, 0);
    }
    let remove = f.h.submit(Command::Remove(t.id())).await.unwrap();
    timeout(TIME, remove.wait()).await.unwrap().unwrap();
    assert_eq!(job.await.unwrap(), Err(Ed2kError::Cancelled));
    assert_eq!(s.read(&mut [0; 1]).await.unwrap(), 0);
    assert!(t.peers().is_empty());
    f.close().await;
}

#[tokio::test]
async fn waiting_upload_can_be_cancelled_and_next_peer_gets_the_slot() {
    let f = Fixture::new().await;
    let t = seed(&f, b"data").await;
    let root = digest(b"data");
    let busy = f.h.upload_ready(t.id(), 0..4).await.unwrap();
    let (mut a, j1) = inbound(&t).await;
    let (mut b, j2) = inbound(&t).await;
    for (rank, s) in [(1, &mut a), (2, &mut b)] {
        s.write_all(&packet(BASE, 0x54, &root)).await.unwrap();
        let (tag, op, bytes) = read(s).await;
        assert_eq!((tag, op, bytes.len(), bytes[0]), (EXT, 0x60, 12, rank));
        assert_eq!(f.h.window_usage().bytes, 0);
    }
    a.write_all(&packet(BASE, 0x56, &[])).await.unwrap();
    j1.await.unwrap().unwrap();
    drop(busy);
    assert_eq!(read(&mut b).await, (BASE, 0x55, vec![]));
    b.write_all(&packet(BASE, 0x47, &ranges(root, 1, 3)))
        .await
        .unwrap();
    let (tag, op, data) = read(&mut b).await;
    assert_eq!(packet(tag, op, &data), response(root, 1, b"at"));
    b.write_all(&packet(BASE, 0x56, &[])).await.unwrap();
    j2.await.unwrap().unwrap();
    assert_eq!(f.h.snapshot(t.id()).await.unwrap().task.uploaded, 2);
    f.close().await;
}

#[tokio::test]
async fn two_instances_share_compressed_blocks_and_agree_on_wire_usage() {
    let a = Fixture::new().await;
    let b = Fixture::new().await;
    let data = vec![42; BLOCK_SIZE];
    let source = seed(&a, &data).await;
    let target = b.small(&data).await;
    let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
    let address = listener.local_addr().unwrap();
    let deadline = Instant::now() + TIME;
    let (start, serve) = tokio::join!(
        target.connect(
            address,
            Config {
                user_hash: [2; 16],
                expected_user: Some([1; 16]),
                ..config()
            },
            deadline
        ),
        async {
            let (s, _) = timeout(TIME, listener.accept()).await.unwrap().unwrap();
            source.accept(s, config(), deadline).await
        }
    );
    start.unwrap();
    serve.unwrap();
    let sent = a.h.bandwidth().usage(Scope::Direction(Upload)).transferred;
    let received = b.h.bandwidth().usage(Scope::Direction(Down)).transferred;
    assert!(sent > 0 && sent < data.len() as u128);
    assert_eq!(sent, received);
    assert_eq!(a.h.snapshot(source.id()).await.unwrap().task.uploaded, sent);
    assert_eq!(
        b.h.snapshot(target.id()).await.unwrap().task.recoverable,
        BLOCK_SIZE as u64
    );
    assert_eq!(b.bytes(), data);
    a.close().await;
    b.close().await;
}

#[tokio::test]
async fn inbound_churn_reclaims_peer_and_source_without_losing_shared_data() {
    let f = Fixture::new().await;
    let data = b"data";
    let t = seed(&f, data).await;
    let net = f.h.network();
    let original = net.sources(t.id());
    let hash = digest(data);
    let rounds = churn::rounds();
    // 同一服务端口循环接收不同 TCP 连接，避免每轮额外申请一个临时监听端口。
    let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
    for _ in 0..rounds {
        let (mut s, job) = inbound_on(&t, config(), &listener).await;
        s.write_all(&packet(BASE, 0x54, &hash)).await.unwrap();
        let (tag, op, rank) = read(&mut s).await;
        assert_eq!((tag, op, rank.len(), rank[0]), (EXT, 0x60, 12, 1));
        assert_eq!(read(&mut s).await, (BASE, 0x55, vec![]));
        s.write_all(&packet(BASE, 0x47, &ranges(hash, 0, 4)))
            .await
            .unwrap();
        let (tag, op, body) = read(&mut s).await;
        assert_eq!(packet(tag, op, &body), response(hash, 0, data));
        s.write_all(&packet(BASE, 0x56, &[])).await.unwrap();
        timeout(TIME, job).await.unwrap().unwrap().unwrap();
        // 初始下载来源可按自己的截止时刻过期，不能遗留新的临时端口。
        assert!(net.sources(t.id()).iter().all(|s| original.contains(s)));
        assert!(t.peers().is_empty());
        churn::assert_drained(&f.h).await;
    }
    assert_eq!(
        f.h.snapshot(t.id()).await.unwrap().task.uploaded,
        rounds as u128 * data.len() as u128
    );
    f.close().await;
}

#[tokio::test]
async fn malformed_inbound_hello_has_no_response_or_persistent_source() {
    let f = Fixture::new().await;
    let t = seed(&f, b"x").await;
    let count = f.h.network().sources(t.id()).len();
    let mut wrong = hello(false);
    wrong[7..23].fill(1);
    let mut tags = hello(false);
    tags[29..33].copy_from_slice(&65u32.to_le_bytes());
    for request in [wrong, tags, packet(BASE, 1, &[16, 0])] {
        let l = TcpListener::bind("127.0.0.1:0").await.unwrap();
        let mut s = TcpStream::connect(l.local_addr().unwrap()).await.unwrap();
        let (conn, _) = l.accept().await.unwrap();
        s.write_all(&request).await.unwrap();
        assert_eq!(
            t.accept(conn, config(), Instant::now() + TIME).await,
            Err(Ed2kError::Handshake)
        );
        assert_eq!(s.read(&mut [0; 1]).await.unwrap(), 0);
        assert_eq!(f.h.network().sources(t.id()).len(), count);
    }
    f.close().await;
}
