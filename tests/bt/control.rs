use super::*;

#[tokio::test]
async fn missing_piece_still_times_out_during_a_slow_reverse_upload() {
    let f = Fixture::new().await;
    let t = f.task(b"abcdefgh", 4).await;
    let idle = Duration::from_secs(1);
    let (mut s, job) = outbound_with(
        &t,
        Config {
            idle_timeout: idle,
            ..config()
        },
    )
    .await;
    start(&mut s, 0xc0, 0).await;
    assert_eq!(read(&mut s).await, request(6, 0, 0, 4));
    send(&mut s, &[2]).await;
    send(&mut s, &piece(0, 0, b"abcd")).await;
    assert_eq!(read(&mut s).await, [4, 0, 0, 0, 0]);
    assert_eq!(read(&mut s).await, [1]);
    assert_eq!(read(&mut s).await, request(6, 1, 0, 4));
    let bw = f.h.bandwidth();
    bw.set_limit(
        Scope::Direction(Upload),
        download_kernel::Limit::Rate {
            bytes_per_second: 1.try_into().unwrap(),
            burst: 1.try_into().unwrap(),
        },
    );
    // 对端取走第一片，但不回答第二片。写端等待本地令牌不应延长已发出的下载请求。
    send(&mut s, &request(6, 0, 0, 4)).await;
    timeout(idle, async {
        while bw.waiting(Scope::Direction(Upload)) == 0 {
            tokio::task::yield_now().await;
        }
    })
    .await
    .unwrap();
    assert_eq!(
        timeout(3 * idle, job).await.unwrap().unwrap(),
        Err(BtError::Timeout)
    );
    assert_eq!(bw.waiting(Scope::Combined), 0);
    assert_eq!(bw.usage(Scope::Combined).held, 0);
    assert_eq!(f.h.snapshot(t.id()).await.unwrap().task.recoverable, 4);
    // 一秒补充一次令牌，恰好可能和读超时同时发生。已提交的文件复核会在阻塞线程
    // 持有上传许可直到结束，网络会话退出不能让尚未完成的磁盘作业提前归还许可。
    timeout(idle, async {
        while f.h.active().await.unwrap().uploads != 0 {
            tokio::task::yield_now().await;
        }
    })
    .await
    .expect("连接已超时，上传复核仍未释放许可");
    f.close().await;
}

#[tokio::test]
async fn pause_releases_request_restart_publishes_only_durable_prefix() {
    let f = Fixture::new().await;
    let t = f.task(b"abcdef", 4).await;
    let (mut s, job) = outbound(&t).await;
    start(&mut s, 0xc0, 0).await;
    assert_eq!(read(&mut s).await, request(6, 0, 0, 4));
    send(&mut s, &piece(0, 0, b"abcd")).await;
    assert_eq!(read(&mut s).await, [4, 0, 0, 0, 0]);
    assert_eq!(read(&mut s).await, request(6, 1, 0, 2));
    let id = t.id();
    let pause = f.h.submit(Command::Pause(Target::Task(id))).await.unwrap();
    timeout(TIME, pause.wait()).await.unwrap().unwrap();
    assert_eq!(job.await.unwrap(), Err(BtError::Cancelled));
    assert_eq!(s.read(&mut [0; 1]).await.unwrap(), 0);
    let f = Fixture::open(f.close().await).await;
    let t = f.task(b"abcdef", 4).await;
    assert_eq!(t.id(), id);
    assert!(f.h.snapshot(id).await.unwrap().task.paused);
    f.h.submit(Command::Resume(Target::Task(id)))
        .await
        .unwrap()
        .wait()
        .await
        .unwrap();
    f.h.management().prepare_task(id).await.unwrap();
    let (mut s, job) = outbound(&t).await;
    start(&mut s, 0xc0, 0x80).await;
    assert_eq!(read(&mut s).await, request(6, 1, 0, 2));
    send(&mut s, &piece(1, 0, b"ef")).await;
    assert_eq!(read(&mut s).await, [4, 0, 0, 0, 1]);
    assert_eq!(read(&mut s).await, [3]);
    drop(s);
    job.await.unwrap().unwrap();
    assert_eq!(f.h.bandwidth().usage(Scope::Direction(Down)).transferred, 2);
    assert_eq!(fs::read(f.dir.path().join("out")).unwrap(), b"abcdef");
    f.close().await;
}

#[tokio::test]
async fn choke_cancels_the_current_request_and_unchoke_retries_it() {
    let f = Fixture::new().await;
    let t = f.task(b"abcd", 4).await;
    let (mut s, job) = outbound(&t).await;
    start(&mut s, 0x80, 0).await;
    assert_eq!(read(&mut s).await, request(6, 0, 0, 4));
    send(&mut s, &[0]).await;
    assert_eq!(read(&mut s).await, request(8, 0, 0, 4));
    send(&mut s, &[1]).await;
    assert_eq!(read(&mut s).await, request(6, 0, 0, 4));
    drop(s);
    assert_eq!(
        job.await.unwrap(),
        Err(BtError::Io(io::ErrorKind::UnexpectedEof))
    );
    f.close().await;
}

#[tokio::test]
async fn unsafe_bitfields_upload_ranges_and_oversize_frames_fail_closed() {
    let f = Fixture::new().await;
    let t = f.task(b"abcd", 4).await;
    for bad in [
        vec![5, 1],
        vec![5, 0, 0],
        request(6, 0, 0, 16385),
        vec![99; 4097],
        vec![7; 16394],
    ] {
        let (mut s, job) = outbound(&t).await;
        assert_eq!(read(&mut s).await, [5, 0]);
        send(&mut s, &bad).await;
        assert_eq!(job.await.unwrap(), Err(BtError::Wire));
    }
    let (mut s, job) = outbound(&t).await;
    assert_eq!(read(&mut s).await, [5, 0]);
    send(&mut s, &[1]).await;
    send(&mut s, &[5, 0x80]).await;
    assert_eq!(job.await.unwrap(), Err(BtError::Wire));
    assert_eq!(f.h.bandwidth().usage(Scope::Direction(Down)).transferred, 0);
    assert_eq!(f.h.snapshot(t.id()).await.unwrap().task.written, 0);
    f.close().await;
}

#[tokio::test]
async fn cancelled_queued_upload_does_not_start_when_sharing_capacity_returns() {
    let f = Fixture::new().await;
    let t = f.task(b"abcd", 4).await;
    let (mut s, job) = outbound(&t).await;
    start(&mut s, 0x80, 0).await;
    assert_eq!(read(&mut s).await, request(6, 0, 0, 4));
    send(&mut s, &piece(0, 0, b"abcd")).await;
    assert_eq!(read(&mut s).await, [4, 0, 0, 0, 0]);
    assert_eq!(read(&mut s).await, [3]);
    send(&mut s, &[2]).await;
    assert_eq!(read(&mut s).await, [1]);
    let slot = f.h.upload_ready(t.id(), 0..4).await.unwrap();
    send(&mut s, &request(6, 0, 0, 4)).await;
    send(&mut s, &request(8, 0, 0, 4)).await;
    send(&mut s, &[3]).await;
    assert_eq!(read(&mut s).await, [0]);
    drop(slot);
    send(&mut s, &[2]).await;
    assert_eq!(read(&mut s).await, [1]);
    send(&mut s, &request(6, 0, 1, 1)).await;
    assert_eq!(read(&mut s).await, piece(0, 1, b"b"));
    drop(s);
    job.await.unwrap().unwrap();
    assert_eq!(f.h.snapshot(t.id()).await.unwrap().task.uploaded, 1);
    f.close().await;
}

#[tokio::test]
async fn inbound_churn_reclaims_temporary_sources_and_partial_piece_windows() {
    let f = Fixture::new().await;
    let data = vec![9; 16384];
    let t = f.task(&data, data.len()).await;
    let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
    let address = listener.local_addr().unwrap();
    let hash = t.torrent().info_hash();
    let net = f.h.network();
    for round in 0..churn::rounds() {
        let mut peer = TcpStream::connect(address).await.unwrap();
        peer.set_nodelay(true).unwrap();
        let (stream, _) = listener.accept().await.unwrap();
        let task = t.clone();
        let job =
            tokio::spawn(async move { task.accept(stream, config(), Instant::now() + TIME).await });
        peer.write_all(&handshake(hash, THEIR)).await.unwrap();
        let mut hello = [0; 68];
        timeout(TIME, peer.read_exact(&mut hello))
            .await
            .unwrap()
            .unwrap();
        assert_eq!(&hello[28..48], hash);
        start(&mut peer, 0x80, 0).await;
        assert_eq!(read(&mut peer).await, request(6, 0, 0, data.len() as u32));
        // 分段收到正文后对端断开，不能给下一轮留下分片占用或临时端口。
        let block = piece(0, 0, &data);
        peer.write_u32(block.len() as u32).await.unwrap();
        for part in block[..521].chunks(41) {
            peer.write_all(part).await.unwrap();
        }
        drop(peer);
        assert!(timeout(TIME, job).await.unwrap().unwrap().is_err());
        churn::assert_drained(&f.h).await;
        assert!(
            net.sources(t.id()).is_empty(),
            "第 {round} 轮入站来源未释放"
        );
        assert_eq!(f.h.snapshot(t.id()).await.unwrap().task.recoverable, 0);
    }
    f.close().await;
}

#[tokio::test]
async fn inbound_wrong_swarm_or_self_never_receives_a_handshake() {
    let f = Fixture::new().await;
    let t = f.task(b"abcd", 4).await;
    for hello in [
        handshake([0; 20], THEIR),
        handshake(t.torrent().info_hash(), OUR),
        handshake(t.torrent().info_hash(), [3; 20]),
    ] {
        let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
        let mut client = TcpStream::connect(listener.local_addr().unwrap())
            .await
            .unwrap();
        let (stream, _) = listener.accept().await.unwrap();
        client.write_all(&hello).await.unwrap();
        assert_eq!(
            t.accept(stream, config(), Instant::now() + TIME).await,
            Err(BtError::Handshake)
        );
        assert_eq!(client.read(&mut [0; 1]).await.unwrap(), 0);
    }
    assert_eq!(
        f.h.bandwidth().control_usage(Upload).messages.transferred,
        0
    );
    assert!(f.h.network().sources(t.id()).is_empty());
    f.close().await;
}

#[tokio::test]
async fn removing_task_with_inflight_block_closes_socket_and_drains_resources() {
    let f = Fixture::new().await;
    let t = f.task(b"abcd", 4).await;
    let (mut s, job) = outbound(&t).await;
    start(&mut s, 0x80, 0).await;
    assert_eq!(read(&mut s).await, request(6, 0, 0, 4));
    f.h.submit(Command::Remove(t.id()))
        .await
        .unwrap()
        .wait()
        .await
        .unwrap();
    assert_eq!(
        timeout(Duration::from_secs(1), job).await.unwrap().unwrap(),
        Err(BtError::Cancelled)
    );
    assert_eq!(s.read(&mut [0; 1]).await.unwrap(), 0);
    f.close().await;
}

// 冻结换速期间的时钟，清空已有额度后每秒仅补一字节。
pub(super) async fn throttle(f: &Fixture, direction: download_kernel::Direction) {
    use download_kernel::ControlBudget;
    use tokio_util::sync::CancellationToken;
    let bw = f.h.bandwidth();
    let mut budget = ControlBudget {
        bytes_per_second: 1000000.try_into().unwrap(),
        burst_bytes: 1024.try_into().unwrap(),
        messages_per_second: 1000.try_into().unwrap(),
        burst_messages: 2.try_into().unwrap(),
        max_message: 1024.try_into().unwrap(),
        max_waiters: 2.try_into().unwrap(),
    };
    tokio::time::pause();
    bw.set_control(direction, budget).unwrap();
    bw.control_message(direction, 1024, &CancellationToken::new(), || Ok(()))
        .await
        .unwrap();
    budget.bytes_per_second = 1.try_into().unwrap();
    bw.set_control(direction, budget).unwrap();
    tokio::time::resume();
}

#[tokio::test]
async fn keepalive_refreshes_idle_but_cannot_extend_a_block_request() {
    // 分段推进时钟，真实回环套接字收发时恢复时钟。
    async fn advance() {
        tokio::time::pause();
        tokio::time::advance(Duration::from_millis(1300)).await;
        tokio::time::resume();
    }

    let f = Fixture::new().await;
    let t = f.task(b"abcd", 4).await;
    let (mut s, job) = outbound_with(
        &t,
        Config {
            idle_timeout: Duration::from_secs(2),
            ..config()
        },
    )
    .await;
    assert_eq!(read(&mut s).await, [5, 0]);
    send(&mut s, &[5, 0x80]).await;
    assert_eq!(read(&mut s).await, [2]);
    let bw = f.h.bandwidth();
    for pending in [false, true] {
        let before = bw.control_usage(Down).bytes.transferred;
        advance().await;
        send(&mut s, &[]).await;
        timeout(Duration::from_millis(500), async {
            while bw.control_usage(Down).bytes.transferred < before + 4 {
                tokio::task::yield_now().await;
            }
        })
        .await
        .unwrap();
        assert_eq!(bw.usage(Scope::Direction(Down)).transferred, 0);
        advance().await;
        if !pending {
            send(&mut s, &[1]).await;
            assert_eq!(read(&mut s).await, request(6, 0, 0, 4));
        }
    }
    assert_eq!(
        timeout(Duration::from_millis(500), job)
            .await
            .unwrap()
            .unwrap(),
        Err(BtError::Timeout)
    );
    f.close().await;
}

#[tokio::test]
async fn framed_noise_and_duplicate_blocks_do_not_displace_real_responses() {
    let f = Fixture::new().await;
    let t = f.task(b"abcdefgh", 4).await;
    let (mut s, job) = outbound(&t).await;
    assert_eq!(read(&mut s).await, [5, 0]);
    send(&mut s, &[1, 1]).await;
    send(&mut s, &[4, 0, 0, 0, 99]).await;
    send(&mut s, &[20]).await;
    send(&mut s, &[5, 0xc0]).await;
    send(&mut s, &[1]).await;
    assert_eq!(read(&mut s).await, [2]);
    assert_eq!(read(&mut s).await, request(6, 0, 0, 4));
    send(&mut s, &piece(0, 0, b"bad")).await;
    send(&mut s, &piece(u32::MAX, u32::MAX, b"abcd")).await;
    send(&mut s, &piece(0, 0, b"abcd")).await;
    assert_eq!(read(&mut s).await, [4, 0, 0, 0, 0]);
    assert_eq!(read(&mut s).await, request(6, 1, 0, 4));
    send(&mut s, &piece(0, 0, b"xxxx")).await;
    send(&mut s, &[98, 0, 0, 0, 1, 1]).await;
    send(&mut s, &piece(1, 0, b"efgh")).await;
    assert_eq!(read(&mut s).await, [4, 0, 0, 0, 1]);
    assert_eq!(read(&mut s).await, [3]);
    drop(s);
    job.await.unwrap().unwrap();
    assert_eq!(fs::read(f.dir.path().join("out")).unwrap(), b"abcdefgh");
    assert_eq!(f.h.bandwidth().usage(Scope::Direction(Down)).transferred, 8);
    f.close().await;
}

#[tokio::test]
async fn repeated_bad_frames_are_bounded_without_publishing() {
    let f = Fixture::new().await;
    let t = f.task(b"abcd", 4).await;
    let (mut s, job) = outbound(&t).await;
    start(&mut s, 0x80, 0).await;
    assert_eq!(read(&mut s).await, request(6, 0, 0, 4));
    for _ in 0..8 {
        send(&mut s, &[98]).await;
    }
    send(&mut s, &piece(0, 0, b"bad")).await;
    assert_eq!(
        timeout(TIME, job).await.unwrap().unwrap(),
        Err(BtError::Wire)
    );
    assert_eq!(f.h.snapshot(t.id()).await.unwrap().task.written, 0);
    f.close().await;
}

#[tokio::test]
async fn short_noise_can_only_recover_an_exact_outstanding_piece_header() {
    let f = Fixture::new().await;
    let t = f.task(b"abcdefgh", 4).await;
    let (mut s, job) = outbound(&t).await;
    start(&mut s, 0xc0, 0).await;
    assert_eq!(read(&mut s).await, request(6, 0, 0, 4));
    s.write_all(b"junk!").await.unwrap();
    // 片号不匹配的伪帧头不能取得写盘资格。
    send(&mut s, &piece(1, 0, b"xxxx")).await;
    send(&mut s, &piece(0, 0, b"abcd")).await;
    s.write_all(&[0xff; 64]).await.unwrap();
    assert_eq!(read(&mut s).await, [4, 0, 0, 0, 0]);
    assert_eq!(read(&mut s).await, request(6, 1, 0, 4));
    send(&mut s, &piece(1, 0, b"efgh")).await;
    assert_eq!(read(&mut s).await, [4, 0, 0, 0, 1]);
    assert_eq!(read(&mut s).await, [3]);
    drop(s);
    job.await.unwrap().unwrap();
    assert_eq!(fs::read(f.dir.path().join("out")).unwrap(), b"abcdefgh");
    f.close().await;
}

#[tokio::test]
async fn noise_over_recovery_budget_closes_without_writing() {
    let f = Fixture::new().await;
    let t = f.task(b"abcd", 4).await;
    let (mut s, job) = outbound(&t).await;
    start(&mut s, 0x80, 0).await;
    assert_eq!(read(&mut s).await, request(6, 0, 0, 4));
    s.write_all(&[0xff; 77]).await.unwrap();
    assert_eq!(
        timeout(TIME, job).await.unwrap().unwrap(),
        Err(BtError::Wire)
    );
    assert_eq!(f.h.snapshot(t.id()).await.unwrap().task.written, 0);
    f.close().await;
}
