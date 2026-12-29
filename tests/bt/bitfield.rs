//! 大种子只选最后一个字节。独立回环端逐字节检查帧和尾片，避免创建数 GiB 文件。
use super::*;

async fn last_byte(f: &Fixture, count: usize) -> Task {
    let skipped = (count as u64 - 1) * 16_384;
    let mut raw = format!(
        "d4:infod5:filesld6:lengthi{skipped}e4:pathl1:aeed6:lengthi1e4:pathl1:beee4:name1:x12:piece lengthi16384e6:pieces{}:",
        20 * count
    ).into_bytes();
    raw.resize(raw.len() + 20 * (count - 1), 1);
    raw.extend(Sha1::digest(b"X"));
    raw.extend(b"ee");
    Torrent::parse(&raw)
        .unwrap()
        .add(
            &f.h,
            vec![Entry::Skip(skipped), f.selected("out", 1)],
            false,
        )
        .await
        .unwrap()
}

fn field(count: usize, available: bool) -> Vec<u8> {
    let mut data = vec![0; 1 + count.div_ceil(8)];
    data[0] = 5;
    if available {
        *data.last_mut().unwrap() = 0x80 >> ((count - 1) % 8);
    }
    data
}

async fn expect_field(s: &mut TcpStream, count: usize, available: bool) {
    let expected = field(count, available);
    timeout(TIME, async {
        assert_eq!(s.read_u32().await.unwrap() as usize, expected.len());
        let mut data = vec![0; expected.len()];
        s.read_exact(&mut data).await.unwrap();
        assert!(data == expected, "位图帧内容不符，片数 {count}");
    })
    .await
    .unwrap();
}

async fn download_last(f: &Fixture, t: &Task, count: usize) {
    let bw = f.h.bandwidth();
    let bytes = (5 + count.div_ceil(8)) as u128;
    let (mut s, job) = outbound(t).await;
    expect_field(&mut s, count, false).await;
    let up = bw.control_usage(Upload);
    assert_eq!(up.messages.transferred, 2); // 握手与位图各一条
    assert_eq!(up.bytes.transferred, 68 + bytes);

    let before = bw.control_usage(Down);
    send(&mut s, &field(count, true)).await;
    assert_eq!(read(&mut s).await, [2]);
    let down = bw.control_usage(Down);
    assert_eq!(down.messages.transferred - before.messages.transferred, 1);
    assert_eq!(down.bytes.transferred - before.bytes.transferred, bytes);
    let last = count as u32 - 1;
    send(&mut s, &[1]).await;
    assert_eq!(read(&mut s).await, request(6, last, 0, 1));
    send(&mut s, &piece(last, 0, b"X")).await;
    assert_eq!(read(&mut s).await, [&[4][..], &last.to_be_bytes()].concat());
    assert_eq!(read(&mut s).await, [3]);
    drop(s);
    job.await.unwrap().unwrap();
    assert_eq!(fs::read(f.dir.path().join("out")).unwrap(), b"X");
}

#[tokio::test]
async fn one_bitfield_both_directions_at_and_over_control_limit() {
    for count in [524_248usize, 524_249] {
        let f = Fixture::new().await;
        let t = last_byte(&f, count).await;
        download_last(&f, &t, count).await;

        // 重新连接，完整位图中只能发布已通过校验的最后一片。
        let (mut s, job) = outbound(&t).await;
        expect_field(&mut s, count, true).await;
        drop(s);
        job.await.unwrap().unwrap();
        f.close().await;
    }
}

#[tokio::test]
async fn encrypted_peers_keep_stream_aligned_after_different_bitfield_segments() {
    let a = Fixture::new().await;
    let b = Fixture::new().await;
    let count = 16_385;
    let seed = last_byte(&a, count).await;
    let dest = last_byte(&b, count).await;
    download_last(&a, &seed, count).await;

    // 两个内核使用不同预算切分同一个帧，后续加密控制消息和正文必须仍能正确解码。
    for (peer, cap) in [(&a, 1024), (&b, 1536)] {
        let mut budget = common::control();
        budget.max_message = cap.try_into().unwrap();
        for dir in [Down, Upload] {
            peer.h.bandwidth().set_control(dir, budget).unwrap();
        }
    }
    let handshakes = crate::observe_handshakes();
    transfer_with(&seed, &dest, &b.h, mse::required(), mse::required()).await;
    assert_eq!(handshakes("Rc4"), (1, 1));
    assert_eq!(fs::read(b.dir.path().join("out")).unwrap(), b"X");
    a.close().await;
    b.close().await;
}

#[tokio::test]
async fn pausing_mid_bitfield_releases_queued_bytes_and_closes_incomplete_stream() {
    for direction in [Down, Upload] {
        let f = Fixture::new().await;
        let count = 2049;
        let t = last_byte(&f, count).await;
        let bw = f.h.bandwidth();
        // 只放行握手和位图的第一段，第二段必须回到控制队列中等待。
        tokio::time::pause();
        tokio::time::advance(Duration::from_secs(1)).await;
        let mut budget = common::control();
        budget.max_message = 128.try_into().unwrap();
        budget.burst_bytes = 196.try_into().unwrap();
        budget.bytes_per_second = 1.try_into().unwrap();
        bw.set_control(direction, budget).unwrap();
        tokio::time::resume();
        let (mut s, job) = outbound(&t).await;
        let data = field(count, false);
        if direction == Down {
            expect_field(&mut s, count, false).await;
            s.write_u32(data.len() as u32).await.unwrap();
            s.write_all(&data[..124]).await.unwrap();
        } else {
            let mut part = [0; 128];
            timeout(TIME, s.read_exact(&mut part))
                .await
                .unwrap()
                .unwrap();
            assert_eq!(part[..4], (data.len() as u32).to_be_bytes());
            assert_eq!(part[4..], data[..124]);
        }
        timeout(TIME, async {
            while bw.control_usage(direction).waiting == 0 {
                tokio::task::yield_now().await;
            }
        })
        .await
        .unwrap();
        let pause =
            f.h.submit(Command::Pause(Target::Task(t.id())))
                .await
                .unwrap();
        timeout(TIME, pause.wait()).await.unwrap().unwrap();
        assert_eq!(job.await.unwrap(), Err(BtError::Cancelled));
        assert_eq!(s.read(&mut [0; 1]).await.unwrap(), 0);
        let usage = bw.control_usage(direction);
        assert_eq!(usage.bytes.transferred, 196);
        assert_eq!(
            (usage.waiting, usage.bytes.held, usage.messages.held),
            (0, 0, 0)
        );
        f.close().await;
    }
}

#[tokio::test]
async fn segmented_bitfield_rejects_bad_lengths_spare_bits_and_truncated_tail() {
    let f = Fixture::new().await;
    let count = 2049;
    let t = last_byte(&f, count).await;
    let bw = f.h.bandwidth();
    let mut budget = common::control();
    budget.max_message = 128.try_into().unwrap();
    budget.burst_bytes = budget.max_message;
    for dir in [Down, Upload] {
        bw.set_control(dir, budget).unwrap();
    }
    let mut bad = field(count, true);
    let n = bad.len() as u32;
    for wrong in [n - 1, n + 1, u32::MAX] {
        let (mut s, job) = outbound(&t).await;
        expect_field(&mut s, count, false).await;
        // 不提供正文，必须在读完帧头时拒绝错误长度。
        s.write_u32(wrong).await.unwrap();
        s.write_u8(5).await.unwrap();
        assert_eq!(job.await.unwrap(), Err(BtError::Wire));
    }
    let (mut s, job) = outbound(&t).await;
    expect_field(&mut s, count, false).await;
    *bad.last_mut().unwrap() |= 1;
    send(&mut s, &bad).await;
    assert_eq!(job.await.unwrap(), Err(BtError::Wire));
    let (mut s, job) = outbound(&t).await;
    expect_field(&mut s, count, false).await;
    s.write_u32(n).await.unwrap();
    s.write_all(&bad[..bad.len() - 1]).await.unwrap();
    s.shutdown().await.unwrap();
    assert_eq!(
        job.await.unwrap(),
        Err(BtError::Io(io::ErrorKind::UnexpectedEof))
    );
    for dir in [Down, Upload] {
        let usage = bw.control_usage(dir);
        assert_eq!(
            (usage.waiting, usage.bytes.held, usage.messages.held),
            (0, 0, 0)
        );
    }
    f.close().await;
}

#[tokio::test]
async fn inbound_handshake_publishes_verified_bitfield_and_have_wakes_download() {
    let f = Fixture::new().await;
    let t = f.task(b"abcdefgh", 4).await;
    let (mut first, first_job) = outbound(&t).await;
    start(&mut first, 0x80, 0).await;
    assert_eq!(read(&mut first).await, request(6, 0, 0, 4));
    send(&mut first, &piece(0, 0, b"abcd")).await;
    assert_eq!(read(&mut first).await, [4, 0, 0, 0, 0]);
    assert_eq!(read(&mut first).await, [3]);
    drop(first);
    first_job.await.unwrap().unwrap();

    let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
    let mut peer = TcpStream::connect(listener.local_addr().unwrap())
        .await
        .unwrap();
    let (stream, _) = listener.accept().await.unwrap();
    let hash = t.torrent().info_hash();
    let job = tokio::spawn(async move { t.accept(stream, config(), Instant::now() + TIME).await });
    peer.write_all(&handshake(hash, THEIR)).await.unwrap();
    let mut hello = [0; 68];
    timeout(TIME, peer.read_exact(&mut hello))
        .await
        .unwrap()
        .unwrap();
    assert_eq!(&hello[28..48], hash);
    // 未请求元数据，也未发送 Interested，Rust 应主动公布已校验的第 0 片。
    assert_eq!(read(&mut peer).await, [5, 0x80]);
    send(&mut peer, &[5, 0x80]).await;
    send(&mut peer, &[1]).await;
    assert!(
        timeout(Duration::from_millis(100), peer.read_u8())
            .await
            .is_err()
    );
    send(&mut peer, &[4, 0, 0, 0, 1]).await;
    assert_eq!(read(&mut peer).await, [2]);
    assert_eq!(read(&mut peer).await, request(6, 1, 0, 4));
    send(&mut peer, &piece(1, 0, b"efgh")).await;
    assert_eq!(read(&mut peer).await, [4, 0, 0, 0, 1]);
    assert_eq!(read(&mut peer).await, [3]);
    drop(peer);
    job.await.unwrap().unwrap();
    f.close().await;
}
