use super::*;

// 第一块已落盘，第二块只给两个字节就断开。后续 Peer 只能继承第一块。
async fn leave_first_block(t: &Task, root: Hash, value: u8) {
    let (mut s, job) = start(t, root).await;
    let block = BLOCK_SIZE as u32;
    assert_eq!(read(&mut s).await.2, ranges(root, 0, block));
    s.write_all(&response(root, 0, &vec![value; BLOCK_SIZE]))
        .await
        .unwrap();
    assert_eq!(read(&mut s).await.2, ranges(root, block, block + 4));
    s.write_all(&response(root, block, b"xx")).await.unwrap();
    drop(s);
    assert_eq!(
        job.await.unwrap(),
        Err(Ed2kError::Io(io::ErrorKind::UnexpectedEof))
    );
}

#[tokio::test]
async fn next_peer_keeps_whole_blocks_and_retries_only_bad_inherited_bytes() {
    for value in [1, 2] {
        let f = Fixture::new().await;
        let bytes = vec![1; BLOCK_SIZE + 4];
        let root = digest(&bytes);
        let t = f.small(&bytes).await;
        leave_first_block(&t, root, value).await;
        assert_eq!(f.h.snapshot(t.id()).await.unwrap().task.shareable, 0);
        assert!(f.h.units(t.id()).await.unwrap().is_empty());
        let block = BLOCK_SIZE as u32;
        let (mut s, job) = start(&t, root).await;
        assert_eq!(read(&mut s).await.2, ranges(root, block, block + 4));
        s.write_all(&response(root, block, &[1; 4])).await.unwrap();
        if value != 1 {
            assert_eq!(read(&mut s).await.2, ranges(root, 0, block));
            s.write_all(&response(root, 0, &bytes[..BLOCK_SIZE]))
                .await
                .unwrap();
        }
        assert_eq!(read(&mut s).await.1, 0x56);
        job.await.unwrap().unwrap();
        assert_eq!(f.bytes(), bytes);
        assert_eq!(
            f.h.snapshot(t.id()).await.unwrap().task.shareable,
            bytes.len() as u64
        );
        f.close().await;
    }
}

#[tokio::test]
async fn failed_second_check_releases_the_entire_part_for_a_fresh_peer() {
    let f = Fixture::new().await;
    let bytes = vec![1; BLOCK_SIZE + 4];
    let root = digest(&bytes);
    let t = f.small(&bytes).await;
    leave_first_block(&t, root, 1).await;
    let block = BLOCK_SIZE as u32;
    let (mut s, job) = start(&t, root).await;
    assert_eq!(read(&mut s).await.2, ranges(root, block, block + 4));
    s.write_all(&response(root, block, b"bad!")).await.unwrap();
    assert_eq!(read(&mut s).await.2, ranges(root, 0, block));
    s.write_all(&response(root, 0, &bytes[..BLOCK_SIZE]))
        .await
        .unwrap();
    assert_eq!(job.await.unwrap(), Err(Ed2kError::Integrity(0)));
    assert_eq!(f.h.snapshot(t.id()).await.unwrap().task.shareable, 0);
    leave_first_block(&t, root, 1).await;
    f.close().await;
}

#[tokio::test]
async fn missing_output_on_resume_discards_unverified_block_prefix() {
    let f = Fixture::new().await;
    let bytes = vec![1; BLOCK_SIZE + 4];
    let root = digest(&bytes);
    let t = f.small(&bytes).await;
    leave_first_block(&t, root, 1).await;
    let target = Target::Task(t.id());
    f.h.submit(Command::Pause(target))
        .await
        .unwrap()
        .wait()
        .await
        .unwrap();
    fs::remove_file(f.dir.path().join("out")).unwrap();
    f.h.submit(Command::Resume(target))
        .await
        .unwrap()
        .wait()
        .await
        .unwrap();
    f.h.management().prepare_task(t.id()).await.unwrap();
    assert!(f.bytes().is_empty());
    leave_first_block(&t, root, 1).await;
    f.close().await;
}

// 内容收发需至少三秒，超过两秒的对端空闲上限。等待本地令牌不应判为对端超时。
#[tokio::test]
async fn token_wait_is_not_peer_idle_in_either_direction() {
    let f = Fixture::new().await;
    let t = f.small(b"data").await;
    let root = digest(b"data");
    let slow = download_kernel::Limit::Rate {
        bytes_per_second: 1.try_into().unwrap(),
        burst: 1.try_into().unwrap(),
    };
    let settings = Config {
        idle_timeout: Duration::from_secs(2),
        ..config()
    };
    let bw = f.h.bandwidth();
    bw.set_limit(Scope::Direction(Down), slow);
    let (mut s, job) = dial_with(&t, settings).await;
    identify(&mut s, root).await;
    assert_eq!(read(&mut s).await.1, 0x54);
    s.write_all(&packet(BASE, 0x55, &[])).await.unwrap();
    assert_eq!(read(&mut s).await.1, 0x47);
    s.write_all(&response(root, 0, b"data")).await.unwrap();
    assert_eq!(read(&mut s).await.1, 0x56);
    job.await.unwrap().unwrap();
    assert_eq!(bw.usage(Scope::Direction(Down)).transferred, 4);

    bw.set_limit(Scope::Direction(Upload), slow);
    let (mut s, job) = inbound_with(&t, settings).await;
    s.write_all(&packet(BASE, 0x54, &root)).await.unwrap();
    assert_eq!(read(&mut s).await.1, 0x60);
    assert_eq!(read(&mut s).await.1, 0x55);
    s.write_all(&packet(BASE, 0x47, &ranges(root, 0, 4)))
        .await
        .unwrap();
    let (tag, code, data) = read(&mut s).await;
    assert_eq!(packet(tag, code, &data), response(root, 0, b"data"));
    s.write_all(&packet(BASE, 0x56, &[])).await.unwrap();
    job.await.unwrap().unwrap();
    assert_eq!(bw.usage(Scope::Direction(Upload)).transferred, 4);
    f.close().await;
}

fn packed(hash: Hash, total: usize, fragment: &[u8]) -> Vec<u8> {
    let mut payload = hash.to_vec();
    payload.extend(0u32.to_le_bytes());
    payload.extend((total as u32).to_le_bytes());
    payload.extend(fragment);
    packet(EXT, 0x40, &payload)
}

#[tokio::test]
async fn fragment_boundaries_do_not_affect_zlib_checksum_or_wire_accounting() {
    let f = Fixture::new().await;
    let data = [b'a'; 1024];
    let hash = digest(&data);
    let t = f.small(&data).await;
    let (mut s, job) = start(&t, hash).await;
    assert_eq!(read(&mut s).await.1, 0x47);
    // 由独立的 zlib 实现生成，每个压缩字节分别置于一帧，校验尾也被拆开。
    let z = hex::decode("789c4b4c1c05a360148c540000f3788410").unwrap();
    let bytes = z
        .iter()
        .flat_map(|v| packed(hash, z.len(), &[*v]))
        .collect::<Vec<_>>();
    s.write_all(&bytes).await.unwrap();
    assert_eq!(read(&mut s).await.1, 0x56);
    job.await.unwrap().unwrap();
    assert_eq!(f.bytes(), data);
    assert_eq!(
        f.h.bandwidth().usage(Scope::Direction(Down)).transferred,
        z.len() as u128
    );
    f.close().await;
}

#[tokio::test]
async fn truncated_zlib_excess_output_trailing_and_checksum_fail_before_disk() {
    let f = Fixture::new().await;
    let data = [b'a'; 1024];
    let hash = digest(&data);
    let t = f.small(&data).await;
    for vector in [
        "789c4b4c1c05a360148c540000f37884",
        "789c4b4c1c05a360148c58000077f88471",
        "789c4b4c1c05a360148c540000f3788410ab",
        "789c4b4c1c05a360148c540000f3788411",
        "789c4b4c4a4e010003d8018b",
    ] {
        let (mut s, job) = start(&t, hash).await;
        assert_eq!(read(&mut s).await.1, 0x47);
        let z = hex::decode(vector).unwrap();
        s.write_all(&packed(hash, z.len(), &z)).await.unwrap();
        assert_eq!(job.await.unwrap(), Err(Ed2kError::Compression));
        assert_eq!(f.h.snapshot(t.id()).await.unwrap().task.shareable, 0);
        assert!(f.bytes().is_empty());
    }
    f.close().await;
}

pub(super) async fn verified_high_tail(f: &Fixture) -> (Task, Hash, u64) {
    let first = 442 * PART_SIZE;
    assert!(first > u32::MAX.into());
    let mut hashes = vec![[4; 16]; 442];
    hashes.push(digest(b"abc"));
    let root = digest(hashes.as_flattened());
    let t = f.add(&url(first + 3, root)).await;
    let (mut s, job) = dial(&t).await;
    identify(&mut s, root).await;
    assert_eq!(read(&mut s).await.1, 0x4f);
    let mut status = root.to_vec();
    status.extend(443u16.to_le_bytes());
    let mut bits = [0; 56];
    bits[55] = 4;
    status.extend(bits);
    s.write_all(&packet(BASE, 0x50, &status)).await.unwrap();
    assert_eq!(read(&mut s).await.1, 0x51);
    let mut proof = root.to_vec();
    proof.extend(443u16.to_le_bytes());
    proof.extend(hashes.as_flattened());
    s.write_all(&packet(BASE, 0x52, &proof)).await.unwrap();
    assert_eq!(read(&mut s).await.1, 0x54);
    s.write_all(&packet(BASE, 0x55, &[])).await.unwrap();
    let mut expected = root.to_vec();
    for v in [first, 0, 0, first + 3, 0, 0] {
        expected.extend(v.to_le_bytes());
    }
    assert_eq!(read(&mut s).await, (EXT, 0xa3, expected));
    let mut response = root.to_vec();
    response.extend(first.to_le_bytes());
    response.extend((first + 3).to_le_bytes());
    response.extend(b"abc");
    s.write_all(&packet(EXT, 0xa2, &response)).await.unwrap();
    assert_eq!(job.await.unwrap(), Err(Ed2kError::Unavailable));
    let units = f.h.units(t.id()).await.unwrap();
    assert_eq!(units[0].range, first..first + 3);
    assert_eq!(f.h.snapshot(t.id()).await.unwrap().task.recoverable, 3);
    (t, root, first)
}

#[tokio::test]
async fn high_part_uses_three_64_bit_starts_followed_by_three_exclusive_ends() {
    let f = Fixture::new().await;
    let (t, root, first) = verified_high_tail(&f).await;
    let (mut peer, job) = inbound(&t).await;
    peer.write_all(&packet(BASE, 0x54, &root)).await.unwrap();
    assert_eq!(read(&mut peer).await.1, 0x60);
    assert_eq!(read(&mut peer).await.1, 0x55);
    let mut req = root.to_vec();
    for v in [first, 0, 0, first + 3, 0, 0] {
        req.extend(v.to_le_bytes());
    }
    peer.write_all(&packet(EXT, 0xa3, &req)).await.unwrap();
    let mut upload = root.to_vec();
    upload.extend(first.to_le_bytes());
    upload.extend((first + 3).to_le_bytes());
    upload.extend(b"abc");
    assert_eq!(read(&mut peer).await, (EXT, 0xa2, upload));
    peer.write_all(&packet(BASE, 0x56, &[])).await.unwrap();
    job.await.unwrap().unwrap();
    f.close().await;
}

#[tokio::test]
async fn global_limit_blocks_an_inflight_response_then_releases_without_redial() {
    let f = Fixture::new().await;
    let t = f.small(b"abc").await;
    let hash = digest(b"abc");
    let (mut s, job) = start(&t, hash).await;
    assert_eq!(read(&mut s).await.1, 0x47);
    let bw = f.h.bandwidth();
    bw.set_limit(Scope::Combined, download_kernel::Limit::Blocked);
    let before = bw.control_usage(Down).messages.transferred;
    s.write_all(&response(hash, 0, b"abc")).await.unwrap();
    timeout(TIME, async {
        while bw.control_usage(Down).messages.transferred == before {
            tokio::task::yield_now().await;
        }
    })
    .await
    .unwrap();
    assert_eq!(f.h.window_usage().bytes, 3);
    assert_eq!(bw.usage(Scope::Direction(Down)).transferred, 0);
    assert!(f.bytes().is_empty());
    bw.set_limit(Scope::Combined, download_kernel::Limit::Unlimited);
    assert_eq!(read(&mut s).await.1, 0x56);
    job.await.unwrap().unwrap();
    assert_eq!(bw.usage(Scope::Direction(Down)).transferred, 3);
    f.close().await;
}

#[tokio::test]
async fn truncated_or_overlapping_data_never_becomes_recoverable() {
    let f = Fixture::new().await;
    let t = f.small(b"abcd").await;
    let root = digest(b"abcd");
    for bad in [
        response([4; 16], 0, b"abcd"),
        response(root, 1, b"abcd"),
        response(root, 0, b"abcde"),
        packet(BASE, 0x46, &root),
        [response(root, 0, b"ab"), response(root, 0, b"ab")].concat(),
    ] {
        let (mut s, job) = start(&t, root).await;
        assert_eq!(read(&mut s).await.1, 0x47);
        s.write_all(&bad).await.unwrap();
        assert_eq!(job.await.unwrap(), Err(Ed2kError::Wire));
        assert!(f.bytes().is_empty());
    }
    let (mut s, job) = start(&t, root).await;
    assert_eq!(read(&mut s).await.1, 0x47);
    let mut bytes = response(root, 0, b"abcd");
    bytes.pop();
    s.write_all(&bytes).await.unwrap();
    drop(s);
    assert_eq!(
        job.await.unwrap(),
        Err(Ed2kError::Io(io::ErrorKind::UnexpectedEof))
    );
    assert_eq!(f.h.snapshot(t.id()).await.unwrap().task.recoverable, 0);
    assert_eq!(
        f.h.upload_ready(t.id(), 0..1).await.err(),
        Some(Error::NotVerified)
    );
    f.close().await;
}

#[tokio::test]
async fn out_of_order_middle_block_survives_disconnect() {
    let f = Fixture::new().await;
    let bytes = vec![7; 2 * BLOCK_SIZE + 4];
    let root = digest(&bytes);
    let t = f.small(&bytes).await;
    let block = BLOCK_SIZE as u32;
    let (mut s, job) = start(&t, root).await;
    for (a, b) in [(0, block), (block, 2 * block), (2 * block, 2 * block + 4)] {
        assert_eq!(read(&mut s).await.2, ranges(root, a, b));
    }
    s.write_all(&response(root, block, &bytes[BLOCK_SIZE..2 * BLOCK_SIZE]))
        .await
        .unwrap();
    drop(s);
    assert!(job.await.unwrap().is_err());
    let (mut s, job) = start(&t, root).await;
    assert_eq!(read(&mut s).await.2, ranges(root, 0, block));
    assert_eq!(read(&mut s).await.2, ranges(root, 2 * block, 2 * block + 4));
    s.write_all(&response(root, 2 * block, &bytes[2 * BLOCK_SIZE..]))
        .await
        .unwrap();
    s.write_all(&response(root, 0, &bytes[..BLOCK_SIZE]))
        .await
        .unwrap();
    assert_eq!(read(&mut s).await.1, 0x56);
    job.await.unwrap().unwrap();
    assert_eq!(f.bytes(), bytes);
    f.close().await;
}

#[tokio::test]
async fn integrity_failure_rolls_back_progress_and_never_publishes_invalid_data() {
    let f = Fixture::new().await;
    let t = f.small(b"real").await;
    let hash = digest(b"real");
    let (mut a, j) = start(&t, hash).await;
    assert_eq!(read(&mut a).await.1, 0x47);
    a.write_all(&response(hash, 0, b"fake")).await.unwrap();
    assert_eq!(j.await.unwrap(), Err(Ed2kError::Integrity(0)));
    let s = f.h.snapshot(t.id()).await.unwrap().task;
    assert_eq!(
        (s.written, s.verified, s.recoverable, s.shareable),
        (0, 0, 0, 0)
    );
    f.close().await;
}
